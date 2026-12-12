"""
Regular Expression Operations - Phase 20

SQL regular expression functions.
"""

from typing import Any, Dict, List, Optional, Callable, Pattern
import re


def regex_match(
    text: str,
    pattern: str,
    flags: str = ''
) -> bool:
    """
    Check if text matches regex pattern.

    SQL: text ~ pattern  (case-sensitive)
    SQL: text ~* pattern (case-insensitive)

    Args:
        text: Text to match
        pattern: Regex pattern
        flags: Regex flags (i=ignore case, m=multiline, s=dotall)

    Returns:
        True if pattern matches anywhere in text
    """
    if text is None or pattern is None:
        return False

    re_flags = _parse_flags(flags)

    try:
        return bool(re.search(pattern, text, re_flags))
    except re.error:
        return False


def regex_matches(
    text: str,
    pattern: str,
    flags: str = ''
) -> Optional[List[str]]:
    """
    Find all matches of pattern in text.

    SQL: regexp_matches(text, pattern, 'g')

    Returns:
        List of matches, or None if no matches
    """
    if text is None or pattern is None:
        return None

    re_flags = _parse_flags(flags)

    try:
        matches = re.findall(pattern, text, re_flags)
        return matches if matches else None
    except re.error:
        return None


def regex_replace(
    text: str,
    pattern: str,
    replacement: str,
    flags: str = ''
) -> str:
    """
    Replace pattern matches in text.

    SQL: regexp_replace(text, pattern, replacement)

    Args:
        text: Input text
        pattern: Regex pattern to find
        replacement: Replacement string (supports \1, \2 backrefs)
        flags: Regex flags + 'g' for global replace

    Returns:
        Text with replacements
    """
    if text is None:
        return ''
    if pattern is None:
        return text

    global_replace = 'g' in flags
    flags = flags.replace('g', '')
    re_flags = _parse_flags(flags)

    try:
        if global_replace:
            return re.sub(pattern, replacement, text, flags=re_flags)
        else:
            return re.sub(pattern, replacement, text, count=1, flags=re_flags)
    except re.error:
        return text


def regex_split(
    text: str,
    pattern: str,
    flags: str = ''
) -> List[str]:
    """
    Split text by regex pattern.

    SQL: regexp_split_to_array(text, pattern)

    Args:
        text: Text to split
        pattern: Regex pattern to split on
        flags: Regex flags

    Returns:
        List of substrings
    """
    if text is None:
        return []
    if pattern is None:
        return [text]

    re_flags = _parse_flags(flags)

    try:
        return re.split(pattern, text, flags=re_flags)
    except re.error:
        return [text]


def regex_extract(
    text: str,
    pattern: str,
    group: int = 0,
    flags: str = ''
) -> Optional[str]:
    """
    Extract first match of pattern from text.

    SQL: regexp_substr(text, pattern)

    Args:
        text: Input text
        pattern: Regex pattern (with optional capture groups)
        group: Capture group to return (0 = entire match)
        flags: Regex flags

    Returns:
        Matched text or None
    """
    if text is None or pattern is None:
        return None

    re_flags = _parse_flags(flags)

    try:
        match = re.search(pattern, text, re_flags)
        if match:
            if group == 0:
                return match.group(0)
            elif group <= len(match.groups()):
                return match.group(group)
        return None
    except re.error:
        return None


def regex_extract_all(
    text: str,
    pattern: str,
    group: int = 0,
    flags: str = ''
) -> List[str]:
    """
    Extract all matches of pattern from text.

    Args:
        text: Input text
        pattern: Regex pattern
        group: Capture group to return
        flags: Regex flags

    Returns:
        List of matched strings
    """
    if text is None or pattern is None:
        return []

    re_flags = _parse_flags(flags)

    try:
        if group == 0:
            return re.findall(pattern, text, re_flags)
        else:
            results = []
            for match in re.finditer(pattern, text, re_flags):
                if group <= len(match.groups()):
                    results.append(match.group(group))
            return results
    except re.error:
        return []


def regex_count(text: str, pattern: str, flags: str = '') -> int:
    """
    Count matches of pattern in text.

    Args:
        text: Input text
        pattern: Regex pattern
        flags: Regex flags

    Returns:
        Number of matches
    """
    if text is None or pattern is None:
        return 0

    re_flags = _parse_flags(flags)

    try:
        return len(re.findall(pattern, text, re_flags))
    except re.error:
        return 0


def regex_position(
    text: str,
    pattern: str,
    start: int = 1,
    flags: str = ''
) -> Optional[int]:
    """
    Find position of first match.

    SQL: regexp_instr(text, pattern)

    Args:
        text: Input text
        pattern: Regex pattern
        start: Starting position (1-based)
        flags: Regex flags

    Returns:
        1-based position of match, or None if not found
    """
    if text is None or pattern is None:
        return None

    re_flags = _parse_flags(flags)
    search_text = text[start - 1:] if start > 1 else text

    try:
        match = re.search(pattern, search_text, re_flags)
        if match:
            return match.start() + start
        return None
    except re.error:
        return None


def regex_like(text: str, pattern: str) -> bool:
    """
    LIKE pattern matching using SQL wildcards.

    SQL: text LIKE pattern

    Converts SQL wildcards:
    - % -> .*
    - _ -> .
    - Escapes special regex chars
    """
    if text is None or pattern is None:
        return False

    # Escape regex special chars except % and _
    regex_pattern = ''
    i = 0
    while i < len(pattern):
        c = pattern[i]
        if c == '%':
            regex_pattern += '.*'
        elif c == '_':
            regex_pattern += '.'
        elif c == '\\' and i + 1 < len(pattern):
            # Escaped character
            i += 1
            regex_pattern += re.escape(pattern[i])
        elif c in r'\.^$*+?{}[]|()':
            regex_pattern += '\\' + c
        else:
            regex_pattern += c
        i += 1

    # Anchor the pattern
    regex_pattern = '^' + regex_pattern + '$'

    try:
        return bool(re.match(regex_pattern, text))
    except re.error:
        return False


def _parse_flags(flags: str) -> int:
    """Parse flag string into re flags."""
    re_flags = 0
    if 'i' in flags:
        re_flags |= re.IGNORECASE
    if 'm' in flags:
        re_flags |= re.MULTILINE
    if 's' in flags:
        re_flags |= re.DOTALL
    if 'x' in flags:
        re_flags |= re.VERBOSE
    return re_flags


class RegexFunctions:
    """
    Collection of regex functions for SQL execution.
    """

    functions = {
        'regex_match': regex_match,
        'regexp_match': regex_match,
        'regex_matches': regex_matches,
        'regexp_matches': regex_matches,
        'regex_replace': regex_replace,
        'regexp_replace': regex_replace,
        'regex_split': regex_split,
        'regexp_split_to_array': regex_split,
        'regex_extract': regex_extract,
        'regexp_substr': regex_extract,
        'regex_extract_all': regex_extract_all,
        'regex_count': regex_count,
        'regex_position': regex_position,
        'regexp_instr': regex_position,
        'regex_like': regex_like,
    }

    @classmethod
    def get(cls, name: str) -> Optional[Callable]:
        """Get function by name."""
        return cls.functions.get(name.lower())

    @classmethod
    def execute(cls, name: str, *args, **kwargs) -> Any:
        """Execute function by name."""
        func = cls.get(name)
        if func is None:
            raise ValueError(f"Unknown regex function: {name}")
        return func(*args, **kwargs)
