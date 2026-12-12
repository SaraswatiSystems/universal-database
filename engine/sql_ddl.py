"""SQL DDL statements executed against the DatabaseEngine facade.

Supported:
    CREATE TABLE [IF NOT EXISTS] t (col TYPE [NOT NULL] [UNIQUE] [PRIMARY KEY]
        [DEFAULT literal] [CHECK (expr)], ..., [PRIMARY KEY (a, ...)],
        [UNIQUE (a, ...)], [CHECK (expr)]) [USING row|column|lsm|btree]
    DROP TABLE [IF EXISTS] t
    CREATE [UNIQUE] INDEX [IF NOT EXISTS] name ON t [USING hash|btree] (a, ...)
    DROP INDEX [IF EXISTS] name [ON t]   (without ON the table is the single visible
        user table holding that index; several -> ValueError, none -> KeyError)
    ALTER TABLE t ADD [COLUMN] c TYPE [NOT NULL | NULL] [DEFAULT literal | DEFAULT NULL]
    ALTER TABLE t DROP [COLUMN] c
    ALTER TABLE t RENAME [COLUMN] a TO b
    ALTER TABLE t ADD [CONSTRAINT name] UNIQUE (a, ...)
    ALTER TABLE t ADD [CONSTRAINT name] FOREIGN KEY (c) REFERENCES p (k)
        [ON DELETE CASCADE|RESTRICT|NO ACTION|SET NULL|SET DEFAULT]
    TRUNCATE [TABLE] t   (AUD28-DDL-1: runs ``DELETE FROM t`` -- FK actions,
        triggers, feeds, CDC and undo all apply, hidden == missing, and inside an
        explicit transaction it is undone by ROLLBACK like any DELETE)

Constraint clauses (UNIQUE / PRIMARY KEY / CHECK / DEFAULT) need the engine to be
created with ``enable_constraints=True``; ALTER TABLE needs
``enable_schema_evolution=True``. A clause that cannot be honoured raises instead of
being silently ignored.

NULL semantics: SQL-created columns are nullable unless declared NOT NULL, PRIMARY
KEY (inline or table-level) or auto-increment; the flag is stored as the catalog
column option ``nullable``. An explicit NULL stays NULL; only an omitted column gets
its DEFAULT. Tables created via ``create_table()`` with plain types, and catalogs
persisted before this change (no ``nullable`` option), stay strict: every column must
be present, exactly as before. "Strict" means *present*, not *non-NULL*: such columns
still accept an explicit NULL (legacy behaviour). Only SQL ``NOT NULL`` rejects NULL,
on INSERT, UPDATE, UPSERT and on NEW rows rewritten by BEFORE triggers.

CHECK uses SQL three-valued logic: it fails only when FALSE; UNKNOWN (e.g. ``c > 0``
with c NULL) passes. ``ON DELETE SET DEFAULT`` cannot verify its DEFAULT against the
parent at CREATE time (the parent may arrive later); if the DEFAULT has no parent row
when a parent is deleted, that DELETE raises ``ConstraintViolationError`` naming SET
DEFAULT and the whole statement rolls back.
"""

import re
from typing import TYPE_CHECKING, Any, Dict, List, Optional

if TYPE_CHECKING:  # pragma: no cover
    from engine.database_engine import DatabaseEngine

_FLAGS = re.IGNORECASE | re.DOTALL
_IDENT = r'[A-Za-z_]\w*'


#: Raised for any DDL executed with a txn_id (DDL is autocommit-only).
DDL_IN_TXN_ERROR = "DDL not allowed inside an explicit transaction"


def _ok(message: str) -> List[Dict[str, Any]]:
    return [{'result': message}]


def _split_top_commas(text: str) -> List[str]:
    """Split on commas outside parentheses and quotes."""
    parts, depth, quote, start = [], 0, None, 0
    for i, ch in enumerate(text):
        if quote:
            if ch == quote:
                quote = None
        elif ch in ("'", '"'):
            quote = ch
        elif ch == '(':
            depth += 1
        elif ch == ')':
            depth -= 1
        elif ch == ',' and depth == 0:
            parts.append(text[start:i].strip())
            start = i + 1
    tail = text[start:].strip()
    if tail:
        parts.append(tail)
    return parts


def _parse_literal(text: str) -> Any:
    """Parse a DEFAULT literal: number, quoted string, TRUE/FALSE/NULL."""
    t = text.strip()
    if len(t) >= 2 and t[0] == t[-1] == "'":
        return t[1:-1].replace("''", "'")
    up = t.upper()
    if up == 'NULL':
        return None
    if up in ('TRUE', 'FALSE'):
        return up == 'TRUE'
    try:
        return int(t)
    except ValueError:
        pass
    try:
        return float(t)
    except ValueError:
        raise ValueError(f"Unsupported DEFAULT value: {text!r} (literals only)")


def _cols(text: str) -> List[str]:
    cols = [c.strip() for c in text.split(',') if c.strip()]
    for c in cols:
        if not re.fullmatch(_IDENT, c):
            raise ValueError(f"Invalid column name: {c!r}")
    return cols


def _need_constraints(db: "DatabaseEngine", clause: str) -> None:
    if not db._registry.constraints:
        raise RuntimeError(f"{clause} needs constraints; create the engine with "
                           "enable_constraints=True")


def _check_view_depth(db: Any, body: str) -> None:
    """SQL-FN-DOS: refuse a view body too deep to parse before it is stored.

    Only the depth error is surfaced; other parse outcomes are left to the
    view's normal execution path (bodies such as WITH may use another parser).
    """
    qs = getattr(getattr(db, '_registry', None), 'query_sql', None)
    if qs is None:
        return
    try:
        qs.parse(body)
    except ValueError as exc:
        if "too deeply nested" in str(exc):
            raise
    except Exception:
        pass


def execute_ddl(db: "DatabaseEngine", query: str,
                txn_id: Optional[str] = None) -> Optional[List[Dict[str, Any]]]:
    """Run ``query`` if it is a DDL statement; return None if it is not DDL.

    ``txn_id`` is the caller's transaction; any CREATE/ALTER/DROP with a txn_id
    raises RuntimeError (DDL is autocommit-only).
    """
    q = query.strip().rstrip(';').strip()
    head = q[:12].upper()
    m = re.fullmatch(rf'ANALYZE\s+(?:({_IDENT})|"([^"]+)"|`([^`]+)`)', q, _FLAGS)
    if m:
        name = m.group(1) or m.group(2) or m.group(3)
        # AUD15-6: hidden == missing, checked before the optimizer lookup so a
        # bound viewer cannot probe existence. Decision (principal-engineer,
        # 2026-11-12): any reader may ANALYZE; it is not admin-only.
        sec_p = db._sec_principal()
        if sec_p is not None and not db.security_can_read(name, sec_p):
            if db._registry.storage.table_exists(name):
                db._sec_unknown_table(name, sec_p)  # audits, then raises
            raise KeyError(f"Unknown table: {name}")
        optimizer = db._registry.optimizer
        if optimizer is None:
            raise RuntimeError("ANALYZE needs the optimizer; create the engine with "
                               "enable_optimizer=True")
        if name not in db.list_tables():
            raise KeyError(f"Unknown table: {name}")
        optimizer.analyze(name)
        return _ok(f"ANALYZE {name}")
    m = re.fullmatch(rf'TRUNCATE(?:\s+TABLE)?\s+({_IDENT})', q, _FLAGS)
    if m:
        # AUD28-DDL-1: no raw storage clear (it would bypass FK actions, triggers,
        # feeds, CDC and the undo journal); the DELETE path honours all of them and
        # treats a hidden table as missing for bound principals.
        res = db.execute_sql(f"DELETE FROM {m.group(1)}", txn_id=txn_id)
        return res if isinstance(res, list) else _ok(f"TRUNCATE {m.group(1)}")
    if re.match(r'TRUNCATE\b', q, _FLAGS):
        raise ValueError(f"Unsupported TRUNCATE statement: {q!r}")
    if not (head.startswith('CREATE') or head.startswith('DROP') or head.startswith('ALTER')):
        return None
    if txn_id is not None:
        # Decision (principal-engineer): DDL is autocommit-only; it is not undone
        # by rollback, so refuse it inside an explicit transaction.
        raise RuntimeError(DDL_IN_TXN_ERROR)

    m = re.fullmatch(rf'CREATE\s+TABLE\s+(IF\s+NOT\s+EXISTS\s+)?({_IDENT})\s*\((.*)\)'
                     rf'(?:\s+(?:USING|ENGINE\s*=?)\s*(\w+))?', q, _FLAGS)
    if m:
        return _create_table(db, m.group(2), m.group(3), m.group(4), bool(m.group(1)))

    m = re.fullmatch(rf'CREATE\s+(OR\s+REPLACE\s+)?VIEW\s+({_IDENT})\s+AS\s+(SELECT\b.*|WITH\b.*)',
                     q, _FLAGS)
    if m:
        name = m.group(2)
        body = re.sub(r"'(?:[^']|'')*'|\"(?:[^\"]|\"\")*\"|--[^\n]*|/\*.*?\*/", ' ',
                      m.group(3), flags=re.DOTALL)
        if '?' in body:
            raise ValueError("CREATE VIEW cannot use ? parameters; a view stores its "
                             "query text and is re-run later without the bound values")
        _check_view_depth(db, m.group(3))
        if m.group(1) and name in db.view_list():
            db.view_drop(name)
        db.view_create(name, m.group(3))
        return _ok(f"CREATE VIEW {name}")

    m = re.fullmatch(rf'DROP\s+VIEW\s+(IF\s+EXISTS\s+)?({_IDENT})(\s+CASCADE)?', q, _FLAGS)
    if m:
        name = m.group(2)
        if name not in db.view_list():
            if m.group(1):
                return _ok(f"DROP VIEW {name} (did not exist)")
            raise KeyError(f"Unknown view: {name}")
        db.view_drop(name, cascade=bool(m.group(3)))
        return _ok(f"DROP VIEW {name}")

    m = re.fullmatch(rf'DROP\s+TABLE\s+(IF\s+EXISTS\s+)?({_IDENT})', q, _FLAGS)
    if m:
        name = m.group(2)
        if name not in db.list_tables():
            if m.group(1):
                return _ok(f"DROP TABLE {name} (did not exist)")
            raise KeyError(f"Unknown table: {name}")
        db.drop_table(name)
        return _ok(f"DROP TABLE {name}")

    m = re.fullmatch(rf'CREATE\s+(UNIQUE\s+)?INDEX\s+(IF\s+NOT\s+EXISTS\s+)?({_IDENT})\s+ON\s+'
                     rf'({_IDENT})(?:\s+USING\s+(\w+))?\s*\((.*)\)', q, _FLAGS)
    if m:
        unique, if_not, name, table, itype, cols = m.groups()
        itype = (itype or 'hash').lower()
        if itype not in ('hash', 'btree'):
            raise ValueError(f"Unknown index type: {itype}")
        existing = {i['name'] for i in db._registry.index.list_indexes(table)} \
            if db._registry.index else set()
        if name in existing:
            if if_not:
                return _ok(f"CREATE INDEX {name} (already exists)")
            raise ValueError(f"Index '{name}' already exists on '{table}'")
        keys = _cols(cols)
        if unique:
            _need_constraints(db, "CREATE UNIQUE INDEX")
            db.constraint_add_unique(table, keys, constraint_name=name)
        db.create_index(table, name, keys, itype)
        return _ok(f"CREATE {'UNIQUE ' if unique else ''}INDEX {name}")

    m = re.fullmatch(rf'DROP\s+INDEX\s+(IF\s+EXISTS\s+)?({_IDENT})(?:\s+ON\s+({_IDENT}))?', q, _FLAGS)
    if m:
        if_exists, name, table = m.groups()
        if table is None:
            # SQL-DROP-INDEX: resolve the owning table among visible user tables
            # (hidden == missing for a bound principal).
            index = db._registry.index
            cons = db._registry.constraints
            saved = [d for d in db._load_constraint_defs()
                     if d['kind'] == 'unique' and d.get('name') == name]
            p = db._sec_principal()
            hits = []
            for t in db.list_tables():
                if t.startswith('__'):
                    continue
                if p is not None and not db.security_can_read(t, p):
                    continue
                if ((index and any(i['name'] == name for i in index.list_indexes(t)))
                        or (cons and any(u.name == name for u in cons.uniques.get_uniques(t)))
                        or any(d['table'] == t for d in saved)):
                    hits.append(t)
            if not hits:
                if if_exists:
                    return _ok(f"DROP INDEX {name} (did not exist)")
                raise KeyError(f"Unknown index '{name}'")
            if len(hits) > 1:
                raise ValueError("ambiguous index name; use DROP INDEX name ON table")
            table = hits[0]
        index = db._registry.index
        names = {i['name'] for i in index.list_indexes(table)} if index else set()
        # A UNIQUE INDEX is also a unique constraint of the same name (live
        # and/or persisted); it must go too, even if the plain index is absent.
        cons = db._registry.constraints
        live_unique = bool(cons) and any(u.name == name for u in cons.uniques.get_uniques(table))
        saved_unique = any(d['kind'] == 'unique' and d['table'] == table
                           and d.get('name') == name for d in db._load_constraint_defs())
        if name not in names and not live_unique and not saved_unique:
            if if_exists:
                return _ok(f"DROP INDEX {name} (did not exist)")
            raise KeyError(f"Unknown index '{name}' on '{table}'")
        if live_unique:
            db._refuse_feed_key_drop(table, name)
        if name in names:
            index.drop_index(table, name)
        db._forget_index_def(table, name)
        if live_unique:
            cons.uniques.remove_unique(table, name)
        if saved_unique:
            db._forget_constraint_def(table, name)
        return _ok(f"DROP INDEX {name}")

    m = re.fullmatch(rf'ALTER\s+TABLE\s+({_IDENT})\s+(.+)', q, _FLAGS)
    if m:
        return _alter_table(db, m.group(1), m.group(2).strip(), txn_id)

    return None


_RESERVED = {'SELECT', 'FROM', 'WHERE', 'INSERT', 'UPDATE', 'DELETE', 'CREATE', 'DROP',
             'ALTER', 'TABLE', 'INDEX', 'INTO', 'VALUES', 'SET', 'JOIN', 'ON', 'AND', 'OR',
             'NOT', 'NULL', 'GROUP', 'ORDER', 'BY', 'HAVING', 'LIMIT', 'UNION', 'WITH', 'AS',
             'EXPLAIN', 'SHOW', 'DESCRIBE', 'RETURNING', 'CONFLICT', 'USER', 'PRIMARY',
             'KEY', 'UNIQUE', 'CHECK', 'DEFAULT', 'REFERENCES', 'FOREIGN', 'DISTINCT',
             'CASE', 'WHEN', 'THEN', 'ELSE', 'END', 'IN', 'IS', 'LIKE', 'BETWEEN'}


def _parse_references(text: str):
    """Parse 'REFERENCES t (col) [ON DELETE act]' at the start of text.

    Returns ((ref_table, ref_col, action), trailing_text) or (None, text).
    """
    m = re.match(rf'\s*REFERENCES\s+({_IDENT})\s*\(([^)]*)\)\s*', text, _FLAGS)
    if not m:
        return None, text
    rcols = _cols(m.group(2))
    if len(rcols) != 1:
        raise ValueError("Multi-column FOREIGN KEY is not supported")
    tail = text[m.end():]
    act = 'NO ACTION'
    am = re.match(r'ON\s+DELETE\s+(CASCADE|RESTRICT|NO\s+ACTION|SET\s+NULL|SET\s+DEFAULT)\b\s*',
                  tail, _FLAGS)
    if am:
        act = re.sub(r'\s+', ' ', am.group(1).upper())
        tail = tail[am.end():]
    if re.match(r'ON\s+UPDATE\b', tail, _FLAGS):
        raise ValueError("ON UPDATE actions are not supported")
    if re.match(r'ON\s+DELETE\b', tail, _FLAGS):
        raise ValueError(f"Unsupported ON DELETE action: {tail.strip()!r}")
    return (m.group(1), rcols[0], act), tail.strip()


def _create_table(db: "DatabaseEngine", name: str, body: str,
                  engine: Optional[str], if_not_exists: bool) -> List[Dict[str, Any]]:
    if name.upper() in _RESERVED:
        raise ValueError(f"'{name}' is a reserved word and cannot be a table name")
    from engine.database_engine import is_internal_table
    if is_internal_table(name):
        raise ValueError(f"Table name '{name}' is reserved for internal use")
    if name in db.list_tables():
        if if_not_exists:
            return _ok(f"CREATE TABLE {name} (already exists)")
        raise ValueError(f"Table '{name}' already exists")

    schema: Dict[str, type] = {}
    uniques: List[List[str]] = []
    checks: List[str] = []
    defaults: Dict[str, Any] = {}
    fks: List[tuple] = []
    strict: set = set()  # NOT NULL / PRIMARY KEY / auto-increment columns

    for item in _split_top_commas(body):
        up = item.upper()
        tm = re.fullmatch(r'(PRIMARY\s+KEY|UNIQUE)\s*\((.*)\)', item, _FLAGS)
        if tm:
            uniques.append(_cols(tm.group(2)))
            if tm.group(1).upper().startswith('PRIMARY'):
                strict.update(uniques[-1])
            continue
        tm = re.fullmatch(r'CHECK\s*\((.*)\)', item, _FLAGS)
        if tm:
            checks.append(tm.group(1).strip())
            continue
        tm = re.fullmatch(r'FOREIGN\s+KEY\s*\(([^)]*)\)\s*(.*)', item, _FLAGS)
        if tm:
            cols = _cols(tm.group(1))
            if len(cols) != 1:
                raise ValueError("Multi-column FOREIGN KEY is not supported")
            ref, tail = _parse_references(tm.group(2))
            if ref is None or tail:
                raise ValueError(f"Unsupported FOREIGN KEY clause: {item!r}")
            fks.append((cols[0],) + ref)
            continue
        cm = re.match(rf'({_IDENT})\s+(\w+(?:\s*\([^)]*\))?)(.*)$', item, _FLAGS)
        if not cm or up.startswith(('CONSTRAINT ', 'FOREIGN ')):
            raise ValueError(f"Unsupported column definition: {item!r}")
        col, typ, rest = cm.group(1), cm.group(2), cm.group(3)
        auto = typ.upper() in ('SERIAL', 'BIGSERIAL', 'SMALLSERIAL') or bool(re.search(
            r'\bAUTO_?INCREMENT\b|\bGENERATED\s+(?:ALWAYS|BY\s+DEFAULT)\s+AS\s+IDENTITY\b',
            rest, re.IGNORECASE))
        rest = re.sub(r'\bAUTO_?INCREMENT\b|\bGENERATED\s+(?:ALWAYS|BY\s+DEFAULT)\s+AS\s+IDENTITY\b',
                      '', rest, flags=re.IGNORECASE)
        col_type = int if typ.upper().endswith('SERIAL') else db._resolve_type(typ)
        if auto and col_type is not int:
            raise ValueError(f"AUTOINCREMENT column '{col}' must be an integer type")
        schema[col] = {'type': int, 'auto_increment': True} if auto else col_type
        rest_up = rest.upper()
        if re.search(r'\bPRIMARY\s+KEY\b|\bUNIQUE\b', rest_up):
            uniques.append([col])
        if auto or re.search(r'\bPRIMARY\s+KEY\b|\bNOT\s+NULL\b', rest_up):
            strict.add(col)
        ck = re.search(r'\bCHECK\s*\((.*)\)', rest, _FLAGS)
        if ck:
            checks.append(ck.group(1).strip())
            rest = rest[:ck.start()] + rest[ck.end():]
        rm = re.search(r'\bREFERENCES\b.*$', rest, _FLAGS)
        if rm:
            ref, tail = _parse_references(rm.group(0))
            if ref is None:
                raise ValueError(f"Unsupported REFERENCES clause for '{col}': {rm.group(0)!r}")
            fks.append((col,) + ref)
            rest = rest[:rm.start()] + ' ' + tail
        dm = re.search(r"\bDEFAULT\s+('(?:[^']|'')*'|[^\s,]+)", rest, _FLAGS)
        if dm:
            value = _parse_literal(dm.group(1))
            if value is not None:  # DEFAULT NULL == no default
                defaults[col] = value
        leftover = re.sub(r"\bDEFAULT\s+('(?:[^']|'')*'|[^\s,]+)", '', rest, flags=_FLAGS)
        leftover = re.sub(r'\bNOT\s+NULL\b|\bNULL\b|\bPRIMARY\s+KEY\b|\bUNIQUE\b', '',
                          leftover, flags=_FLAGS).strip()
        if leftover:
            raise ValueError(f"Unsupported column option for '{col}': {leftover!r}")

    if not schema:
        raise ValueError("CREATE TABLE needs at least one column")
    if uniques or checks or defaults or fks:
        _need_constraints(db, "UNIQUE/PRIMARY KEY/CHECK/DEFAULT/REFERENCES")
    for fk_col, _rt, _rc, act in fks:
        if fk_col not in schema:
            raise ValueError(f"Unknown column '{fk_col}' in FOREIGN KEY of '{name}'")
    for cols in uniques:
        for c in cols:
            if c not in schema:
                raise ValueError(f"Unknown column '{c}' in key of '{name}'")

    # SQL semantics: a column is nullable unless NOT NULL / PRIMARY KEY / auto-increment.
    for col, spec in list(schema.items()):
        if col not in strict:
            schema[col] = dict(spec, nullable=True) if isinstance(spec, dict) \
                else {'type': spec, 'nullable': True}
        elif not (isinstance(spec, dict) and spec.get('auto_increment')):
            schema[col] = {'type': spec, 'not_null': True}
    db.create_table(name, schema, engine=(engine or 'row').lower())
    try:
        for cols in uniques:
            db.constraint_add_unique(name, cols)
        for i, expr in enumerate(checks):
            db.constraint_add_check(name, expr, f"chk_{name}_{i}")
        if defaults:
            for col, value in defaults.items():
                db.constraint_set_default(name, col, value)
        for fk_col, rt, rc, act in fks:
            db.constraint_add_fk(name, fk_col, rt, rc, on_delete=act)
    except Exception:
        db.drop_table(name)  # no half-created table
        raise
    return _ok(f"CREATE TABLE {name}")


def _alter_table(db: "DatabaseEngine", table: str, action: str,
                 txn_id: Optional[str] = None) -> List[Dict[str, Any]]:
    if table not in db.list_tables():
        raise KeyError(f"Unknown table: {table}")
    m = re.fullmatch(rf'ADD\s+(?:CONSTRAINT\s+({_IDENT})\s+)?CHECK\s*\((.*)\)\s*', action, _FLAGS)
    if m:
        _need_constraints(db, "ALTER TABLE ... ADD CHECK")
        import zlib
        from services.data_plane.core.constraints.check_constraint import CheckExpressionParser
        expr = m.group(2).strip()
        name = m.group(1) or f"chk_{table}_{zlib.crc32(expr.encode()):08x}"
        CheckExpressionParser().parse(expr)  # syntax errors before anything else
        # Facade adds, drains in-flight inserts, scans existing rows (as txn_id sees
        # them) and removes the constraint again if any row is FALSE: no TOCTOU window.
        db.constraint_add_check(table, expr, name, txn_id=txn_id)
        return _ok(f"ALTER TABLE {table} ADD CONSTRAINT {name}")
    m = re.fullmatch(rf'ADD\s+(?:CONSTRAINT\s+({_IDENT})\s+)?UNIQUE\s*\(([^)]*)\)\s*',
                     action, _FLAGS)
    if m:
        _need_constraints(db, "ALTER TABLE ... ADD UNIQUE")
        cols = _cols(m.group(2))
        if not cols or len(set(cols)) != len(cols):
            raise ValueError("UNIQUE needs a non-empty list of distinct columns")
        db.constraint_add_unique(table, cols, constraint_name=m.group(1))
        name = m.group(1) or f"uq_{table}_{'_'.join(cols)}"
        return _ok(f"ALTER TABLE {table} ADD CONSTRAINT {name}")
    m = re.fullmatch(rf'ADD\s+(?:CONSTRAINT\s+({_IDENT})\s+)?FOREIGN\s+KEY\s*\(([^)]*)\)(.*)',
                     action, _FLAGS)
    if m:
        _need_constraints(db, "ALTER TABLE ... ADD FOREIGN KEY")
        fk_cols = _cols(m.group(2))
        if len(fk_cols) != 1:
            raise ValueError("Multi-column FOREIGN KEY is not supported")
        ref, rest = _parse_references(m.group(3))
        if ref is None or rest:
            raise ValueError(f"Unsupported FOREIGN KEY clause: {action!r}")
        db.constraint_add_fk(table, fk_cols[0], ref[0], ref[1],
                             constraint_name=m.group(1), on_delete=ref[2])
        return _ok(f"ALTER TABLE {table} ADD FOREIGN KEY ({fk_cols[0]})")
    m = re.fullmatch(rf"ADD\s+(?:COLUMN\s+)?({_IDENT})\s+(\w+(?:\s*\([^)]*\))?)"
                     rf"((?:\s+(?:NOT\s+NULL|NULL|DEFAULT\s+(?:'(?:[^']|'')*'|\S+)))*)\s*$",
                     action, _FLAGS)
    if m:
        opts = m.group(3) or ''
        dm = re.search(r"\bDEFAULT\s+('(?:[^']|'')*'|\S+)", opts, _FLAGS)
        default = _parse_literal(dm.group(1)) if dm else None
        not_null = bool(re.search(r'\bNOT\s+NULL\b',
                                  re.sub(r"\bDEFAULT\s+('(?:[^']|'')*'|\S+)", '', opts,
                                         flags=_FLAGS), _FLAGS))
        if not_null and default is None and db.select(table):
            raise ValueError(f"Cannot add NOT NULL column '{m.group(1)}' without a "
                             f"DEFAULT to non-empty table '{table}'")
        db.ddl_add_column(table, m.group(1), m.group(2), default,
                          nullable=not not_null, not_null=not_null)
        return _ok(f"ALTER TABLE {table} ADD COLUMN {m.group(1)}")
    m = re.fullmatch(rf'DROP\s+(?:COLUMN\s+)?({_IDENT})', action, _FLAGS)
    if m:
        db.ddl_drop_column(table, m.group(1))
        return _ok(f"ALTER TABLE {table} DROP COLUMN {m.group(1)}")
    m = re.fullmatch(rf'RENAME\s+(?:COLUMN\s+)?({_IDENT})\s+TO\s+({_IDENT})', action, _FLAGS)
    if m:
        db.ddl_rename_column(table, m.group(1), m.group(2))
        return _ok(f"ALTER TABLE {table} RENAME COLUMN {m.group(1)} TO {m.group(2)}")
    raise ValueError(f"Unsupported ALTER TABLE action: {action!r}")
