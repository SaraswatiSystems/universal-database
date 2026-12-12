"""Column-reference helpers for ALTER TABLE vs constraint definitions.

Used by the engine to rename or protect columns that CHECK / UNIQUE / FK /
DEFAULT constraints refer to.
"""
import re
from typing import Any, Dict, List

# A quoted string literal, or a bare identifier.
_TOKEN = re.compile(r"('(?:[^'\\]|\\.)*'|\"(?:[^\"\\]|\\.)*\")|([A-Za-z_][A-Za-z0-9_]*)")


def rename_ident(expression: str, old: str, new: str) -> str:
    """Replace whole-word identifier ``old`` with ``new``, leaving string literals alone."""
    def repl(m: "re.Match[str]") -> str:
        if m.group(2) == old:
            return new
        return m.group(0)
    return _TOKEN.sub(repl, expression)


def expr_mentions(expression: str, column: str) -> bool:
    """True if ``column`` appears as an identifier (not inside a literal) in ``expression``."""
    return any(m.group(2) == column for m in _TOKEN.finditer(expression or ''))


def rename_defs(defs: List[Dict[str, Any]], table: str, old: str,
                new: str) -> List[Dict[str, Any]]:
    """Return persisted constraint defs with ``table.old`` renamed to ``table.new``."""
    out: List[Dict[str, Any]] = []
    for d in defs:
        d = dict(d)
        if d.get('table') == table:
            kind = d.get('kind')
            if kind == 'unique':
                d['columns'] = [new if c == old else c for c in d.get('columns', [])]
            elif kind == 'check':
                d['expression'] = rename_ident(d.get('expression', ''), old, new)
            elif kind in ('fk', 'default') and d.get('column') == old:
                d['column'] = new
        if d.get('kind') == 'fk' and d.get('ref_table') == table and d.get('ref_column') == old:
            d['ref_column'] = new
        out.append(d)
    return out
