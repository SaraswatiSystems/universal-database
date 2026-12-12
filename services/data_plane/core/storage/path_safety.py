"""Map user-supplied names (tables, columns, metrics, streams) to safe file names.

Names made of ``[A-Za-z0-9_]`` (and other URL-unreserved characters such as
``.`` and ``-``) keep their on-disk spelling, so existing data keeps loading.
Anything else is percent-encoded with :func:`urllib.parse.quote`, which is
reversible via :func:`decode_name`.  :func:`safe_join` additionally asserts that
the resolved path stays inside the base directory.
"""

import hashlib
import os
from urllib.parse import quote, unquote

# Leave room for suffixes like '.colb' / '.ndjson' / '.tmp' within the usual
# 255-byte file-name limit.
MAX_COMPONENT_BYTES = 200
_HASH_PREFIX = '~sha256-'


def encode_name(name: str) -> str:
    """Return a single path component that safely represents ``name``.

    Raises:
        ValueError: if ``name`` is not a non-empty string.
    """
    if not isinstance(name, str) or name == '':
        raise ValueError(f"Invalid name {name!r}: must be a non-empty string")
    # quote() leaves '~' alone; escape it so an encoded user name can never
    # start with (forge) the reserved hash prefix below. '%' is always quoted.
    encoded = quote(name, safe='').replace('~', '%7E')
    if encoded in ('.', '..'):
        encoded = encoded.replace('.', '%2E')
    if len(encoded.encode('utf-8')) > MAX_COMPONENT_BYTES:
        # Too long for a file name: use a stable hash. Not reversible from the
        # file name, so callers that list directories must keep the real name in
        # their own metadata (decode_name returns the hashed form unchanged).
        encoded = _HASH_PREFIX + hashlib.sha256(name.encode('utf-8')).hexdigest()
    return encoded


def decode_name(component: str) -> str:
    """Inverse of :func:`encode_name` (hashed long names are returned as-is)."""
    if component.startswith(_HASH_PREFIX):
        return component
    return unquote(component)


def safe_join(base: str, name: str, suffix: str = '') -> str:
    """Join ``base`` with the encoded ``name`` + ``suffix``, confined to ``base``.

    Raises:
        ValueError: if the resolved path would escape ``base``.
    """
    path = os.path.join(base, encode_name(name) + suffix)
    real_base = os.path.realpath(base)
    real_path = os.path.realpath(path)
    if real_path == real_base or os.path.commonpath([real_base, real_path]) != real_base:
        raise ValueError(f"Name {name!r} resolves outside data directory")
    return path


def legacy_components(name: str) -> list:
    """On-disk spellings older code may have used for ``name`` (AUD8-6 r3).

    Returned in lookup order, excluding the current :func:`encode_name` form:
    the percent-encoding before ``~`` was escaped (``quote(name, safe='')``),
    then the raw name (pre path_safety). Only single, non-special path
    components are returned, so a legacy spelling can never escape its base.
    """
    if not isinstance(name, str) or name == '':
        return []
    current = encode_name(name)
    out = []
    for cand in (quote(name, safe=''), name):
        if cand == current or cand in out or cand in ('.', '..'):
            continue
        if '/' in cand or os.sep in cand or (os.altsep and os.altsep in cand) \
                or '\0' in cand:
            continue
        if len(cand.encode('utf-8', 'surrogatepass')) > 255:
            continue
        out.append(cand)
    return out


def resolve_existing(base: str, name: str, suffix: str = '') -> str:
    """Path for ``name`` + ``suffix`` under ``base``, preferring what exists.

    The current encoding (:func:`safe_join`) wins when it exists or when no
    legacy spelling exists; otherwise the first existing legacy spelling from
    :func:`legacy_components` is returned (fallback lookup, nothing is moved).
    A legacy path that resolves outside ``base`` (e.g. a symlink) is ignored.
    """
    path = safe_join(base, name, suffix)
    if os.path.lexists(path):
        return path
    real_base = os.path.realpath(base)
    for cand in legacy_components(name):
        lp = os.path.join(base, cand + suffix)
        if not os.path.lexists(lp):
            continue
        real = os.path.realpath(lp)
        if real != real_base and os.path.commonpath([real_base, real]) == real_base:
            return lp
    return path


def is_canonical_component(component: str) -> bool:
    """True if ``component`` is exactly what :func:`encode_name` produces for
    ``decode_name(component)`` (hashed long names excluded: not reversible)."""
    if component.startswith(_HASH_PREFIX):
        return False
    try:
        return encode_name(unquote(component)) == component
    except ValueError:
        return False


def stem_to_name(component: str) -> str:
    """Best name for an on-disk stem with no recorded real name (AUD8-6 r3).

    A canonical :func:`encode_name` spelling is decoded; anything else is a
    legacy raw name and is returned unchanged (never reinterpreted, so a raw
    ``x%41`` stays ``x%41``). Hashed long names are returned as-is.
    """
    if is_canonical_component(component):
        return unquote(component)
    return component
