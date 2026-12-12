"""
Input caps for the FTS service (AUD4-5, AUD4-6).

Fail closed: every check raises ``ValueError`` with a fixed message and never
echoes the rejected input.

Caps:
    MAX_DOC_ID_CHARS      4096 characters of ``str(doc_id)``
    MAX_DOC_TEXT_CHARS    8 MiB (8_388_608) characters of content plus all
                          field values (as indexed, i.e. ``str(value)``)
    MAX_FIELDS            256 extra fields per document
    MAX_FIELD_NAME_CHARS  256 characters per field name
    MAX_METADATA_BYTES    1 MiB estimated size of the metadata dict
    MAX_SEARCH_LIMIT      100_000 for ``limit`` (search, search_simple,
                          suggest, more_like_this)
    MAX_SEARCH_OFFSET     1_000_000 for ``offset`` of search

AUD25-FTS-4: ``doc_id`` must be a non-empty ``str``; search ``fields`` must
be None or a list/tuple of strings (a bare string is refused, it used to be
iterated per character). A field name that no document has matches nothing
(``[]``), it is not an error: field indexes appear as documents arrive.
Query boosts (``term^2``) must be finite and >= 0 (checked by the parser).
"""

from typing import Any, Dict, Optional

MAX_DOC_ID_CHARS = 4096
MAX_DOC_TEXT_CHARS = 8 * 1024 * 1024
MAX_FIELDS = 256
MAX_FIELD_NAME_CHARS = 256
MAX_METADATA_BYTES = 1024 * 1024
MAX_METADATA_DEPTH = 64
MAX_SEARCH_LIMIT = 100_000
MAX_SEARCH_OFFSET = 1_000_000


def validate_limit(limit: Any, name: str = "limit") -> int:
    """Return ``limit`` if it is an int (not bool) in 1..MAX_SEARCH_LIMIT."""
    if isinstance(limit, bool) or not isinstance(limit, int):
        raise ValueError(f"{name} must be an integer")
    if limit <= 0:
        raise ValueError(f"{name} must be positive")
    if limit > MAX_SEARCH_LIMIT:
        raise ValueError(f"{name} exceeds the maximum of {MAX_SEARCH_LIMIT}")
    return limit


def validate_offset(offset: Any) -> int:
    """Return ``offset`` if it is an int (not bool) in 0..MAX_SEARCH_OFFSET."""
    if isinstance(offset, bool) or not isinstance(offset, int):
        raise ValueError("offset must be an integer")
    if offset < 0:
        raise ValueError("offset must not be negative")
    if offset > MAX_SEARCH_OFFSET:
        raise ValueError(f"offset exceeds the maximum of {MAX_SEARCH_OFFSET}")
    return offset


def validate_search_fields(fields: Any) -> None:
    """``fields`` must be None or a list/tuple of strings (at most MAX_FIELDS + 1)."""
    if fields is None:
        return
    if not isinstance(fields, (list, tuple)):
        raise ValueError("fields must be a list of field names")
    if len(fields) > MAX_FIELDS + 1:
        raise ValueError(f"fields has more than {MAX_FIELDS + 1} names")
    for f in fields:
        if not isinstance(f, str) or not f or len(f) > MAX_FIELD_NAME_CHARS:
            raise ValueError(
                f"field names must be non-empty strings of at most {MAX_FIELD_NAME_CHARS} characters")


def estimate_size(value: Any, cap: int, depth_cap: int = MAX_METADATA_DEPTH) -> int:
    """Estimated serialized size of ``value`` in bytes; raises ValueError once
    the running total exceeds ``cap`` or nesting exceeds ``depth_cap`` (which
    also stops cycles). Strings count their UTF-8 length, numbers 8, None and
    bools 1, containers 2 per item; other objects their ``repr`` length."""
    total = 0
    stack = [(value, 0)]
    while stack:
        v, d = stack.pop()
        if d > depth_cap:
            raise ValueError("metadata is nested too deeply")
        if isinstance(v, str):
            total += len(v) if len(v) > cap else len(v.encode('utf-8', 'surrogatepass'))
        elif isinstance(v, (bytes, bytearray)):
            total += len(v)
        elif v is None or isinstance(v, bool):
            total += 1
        elif isinstance(v, (int, float)):
            total += 8
        elif isinstance(v, dict):
            total += 2
            for k, x in v.items():
                total += 2
                stack.append((k, d + 1))
                stack.append((x, d + 1))
                if total > cap:
                    break
        elif isinstance(v, (list, tuple, set, frozenset)):
            total += 2 * (len(v) + 1)
            if total <= cap:
                stack.extend((x, d + 1) for x in v)
        else:
            total += len(repr(v))
        if total > cap:
            raise ValueError(f"metadata exceeds the maximum of {cap} bytes")
    return total


def validate_document(doc_id: Any, content: Any,
                      fields: Optional[Dict[str, Any]],
                      metadata: Optional[Dict[str, Any]]) -> None:
    """Check doc_id length, total text size, field count/names and metadata size."""
    if doc_id is None:
        raise ValueError("doc_id is required")
    if not isinstance(doc_id, str) or not doc_id:
        raise ValueError("doc_id must be a non-empty string")
    if len(str(doc_id)) > MAX_DOC_ID_CHARS:
        raise ValueError(f"doc_id exceeds the maximum of {MAX_DOC_ID_CHARS} characters")
    if not isinstance(content, str):
        raise ValueError("content must be a string")
    total = len(content)
    if total > MAX_DOC_TEXT_CHARS:
        raise ValueError(f"document text exceeds the maximum of {MAX_DOC_TEXT_CHARS} characters")
    if fields is not None:
        if not isinstance(fields, dict):
            raise ValueError("fields must be a dict")
        if len(fields) > MAX_FIELDS:
            raise ValueError(f"document has more than {MAX_FIELDS} fields")
        for name, val in fields.items():
            if not isinstance(name, str) or len(name) > MAX_FIELD_NAME_CHARS:
                raise ValueError(
                    f"field names must be strings of at most {MAX_FIELD_NAME_CHARS} characters")
            n = len(val) if isinstance(val, str) else len(str(val))
            total += n
            if total > MAX_DOC_TEXT_CHARS:
                raise ValueError(
                    f"document text exceeds the maximum of {MAX_DOC_TEXT_CHARS} characters")
    if metadata is not None:
        if not isinstance(metadata, dict):
            raise ValueError("metadata must be a dict")
        estimate_size(metadata, MAX_METADATA_BYTES)
