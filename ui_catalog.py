"""Data dictionary helpers for the web UI and agents (TODO UI2-1c).

Pure functions over a ``DatabaseEngine``-shaped object; no HTTP, no file I/O
and **no row data access** (never ``select``/``execute_sql``/scans). Only
metadata calls are made: ``list_tables``, ``get_schema``, ``get_table_engine``,
``get_table_stats`` (opt-in), ``security_get_visible_columns``,
``annotation_get`` (UI2-1a contract) plus the constraint/index registries the
gateway already reads. Every optional call is guarded, so a fake engine in
tests or an engine without a feature works.

Visibility rules (see docs/design/WEB_UI_V2.md section 7):

* tables the principal cannot read are omitted entirely (no existence leak,
  FK references to them are dropped too);
* columns come from ``security_get_visible_columns`` when column security is
  on; invisible columns are dropped (fail closed on unexpected errors);
* no sample values, ever; the row-count estimate is withheld from non-admins
  on tables carrying RLS/column policies;
* annotations are advisory metadata and never change access control.

``principal`` is a ``services.data_plane.optional.security.context.Principal``
(``user``, ``roles``) or ``None`` for the trusted embedded caller.
"""

import re
from typing import Any, Callable, Dict, List, Optional, Tuple

SCHEMA_VERSION = 1

CLASSIFICATIONS: Tuple[str, ...] = ("public", "internal", "confidential", "pii")
SENSITIVE: frozenset = frozenset({"confidential", "pii"})

_TABLE_ANN_FIELDS = ("description", "owner", "steward", "tags", "classification")
_COLUMN_ANN_FIELDS = ("description", "tags", "classification")

ReadCheck = Callable[[str], bool]


# ---------------------------------------------------------------------------
# Principal / access helpers
# ---------------------------------------------------------------------------

def _roles(principal: Any) -> set:
    return set(getattr(principal, "roles", ()) or ())


def is_admin(engine: Any, principal: Any) -> bool:
    """True for the trusted caller (``None``) or an admin/RLS-bypass principal.

    Uses the engine's security gate when present (same rule as the gateway),
    otherwise the ``admin`` role. Fails closed on errors.
    """
    if principal is None:
        return True
    gate = getattr(engine, "_sec_gate", None)
    if gate is not None and hasattr(gate, "bypasses"):
        try:
            return bool(gate.bypasses(principal))
        except Exception:
            return False
    return "admin" in _roles(principal)


# NOTE: _can_read and _visible_cols are the only visibility decisions in this
# module. They mirror what the engine enforces today (RLS bypass, secure table
# without a SELECT policy, column policies) and will switch to the single
# engine facade method being decided now. The admin ACL is NOT consulted: the
# engine does not enforce it on reads, so using it would diverge from the
# gateway (non-admins would see no tables with enable_admin on).

def _can_read(engine: Any, principal: Any, table: str) -> bool:
    """Whether ``principal`` may read ``table`` (metadata-only, fail closed)."""
    fn = getattr(engine, "security_can_read", None)
    if callable(fn):
        # SEC-VIS: always the facade with the real principal (admins included).
        try:
            return bool(fn(table, principal))
        except Exception:
            return False
    if is_admin(engine, principal):
        return True
    if table.startswith("__"):
        return False
    gate = getattr(engine, "_sec_gate", None)
    if gate is not None:
        try:
            if table in (getattr(gate, "_secure", None) or ()):
                from services.data_plane.optional.security.row_level_security import (
                    RLSOperation)
                if not gate._has_policy(table, RLSOperation.SELECT):
                    return False
        except Exception:
            return False
    return True


def can_read_table(engine: Any, principal: Any, table: str) -> bool:
    """Public alias of the table visibility rule (see ``_can_read``)."""
    return _can_read(engine, principal, table)


def _visible_cols(engine: Any, principal: Any, table: str) -> List[str]:
    """Visible columns of ``table`` in schema order; [] on error (fail closed)."""
    try:
        schema = engine.get_schema(table) or {}
    except Exception:
        return []
    cols = list(schema.keys())
    vfn = getattr(engine, "security_visible_columns_for", None)
    if callable(vfn):
        # SEC-VIS: always the facade with the real principal (admins included).
        try:
            v = vfn(table, principal)
        except Exception:
            return []
        return [] if v is None else [c for c in cols if c in set(v)]
    fn = getattr(engine, "security_get_visible_columns", None)
    if not callable(fn):
        return cols
    try:
        visible = set(fn(table, _roles(principal)))
    except RuntimeError:
        return cols  # column security not enabled
    except Exception:
        return []
    return [c for c in cols if c in visible]


def _table_restricted(engine: Any, table: str) -> bool:
    gate = getattr(engine, "_sec_gate", None)
    if gate is None or not hasattr(gate, "table_restricted"):
        return False
    try:
        return bool(gate.table_restricted(table))
    except Exception:
        return True


# ---------------------------------------------------------------------------
# Metadata gathering
# ---------------------------------------------------------------------------

def _type_name(t: Any) -> str:
    return getattr(t, "__name__", None) or str(t)


def _clean_annotation(raw: Any, fields: Tuple[str, ...]) -> Dict[str, Any]:
    """Allowlisted annotation fields with defaults (tags list, None elsewhere)."""
    out: Dict[str, Any] = {}
    src = raw if isinstance(raw, dict) else {}
    for f in fields:
        v = src.get(f)
        if f == "tags":
            v = sorted(str(x) for x in v) if isinstance(v, (list, tuple, set)) else []
        elif f == "classification":
            v = v if v in CLASSIFICATIONS else None
        elif v is not None and not isinstance(v, str):
            v = str(v)
        out[f] = v
    return out


def _annotation(engine: Any, table: str, column: Optional[str] = None) -> Any:
    fn = getattr(engine, "annotation_get", None)
    if not callable(fn):
        return None
    try:
        return fn(table, column) if column is not None else fn(table)
    except Exception:
        return None


def _constraints(engine: Any, table: str) -> List[Any]:
    reg = getattr(getattr(engine, "_registry", None), "constraints", None)
    if reg is None:
        return []
    try:
        return list(reg.get_constraints(table))
    except Exception:
        return []


def _ctype(c: Any) -> str:
    t = getattr(c, "constraint_type", None)
    return str(getattr(t, "value", t) or "")


def _indexes(engine: Any, table: str) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    idx = getattr(getattr(engine, "_registry", None), "index", None)
    if idx is not None:
        try:
            for i in idx.list_indexes(table):
                out.append({"name": str(i.get("name")),
                            "columns": [str(k) for k in (i.get("keys") or [])],
                            "unique": bool(i.get("unique", False)),
                            "kind": str(i.get("type") or "hash")})
        except Exception:
            pass
    fn = getattr(engine, "list_advanced_indexes", None)
    if callable(fn):
        try:
            for a in fn():
                if a.get("table") != table:
                    continue
                cols = list(a.get("columns") or ([a["column"]] if a.get("column") else []))
                out.append({"name": str(a.get("name")), "columns": [str(c) for c in cols],
                            "unique": False, "kind": str(a.get("kind"))})
        except Exception:
            pass
    return out


def _column_options(engine: Any, table: str) -> Dict[str, Dict[str, Any]]:
    fn = getattr(engine, "_column_options", None)
    if not callable(fn):
        return {}
    try:
        return fn(table) or {}
    except Exception:
        return {}


def _row_count(engine: Any, table: str, admin: bool) -> Optional[int]:
    if not admin and _table_restricted(engine, table):
        return None  # would reveal the size of RLS-hidden data
    fn = getattr(engine, "get_table_stats", None)
    if not callable(fn):
        return None
    try:
        n = (fn(table) or {}).get("row_count")
    except Exception:
        return None
    return n if isinstance(n, int) and not isinstance(n, bool) else None


_KV_TABLE_FALLBACK = "kv_store"


def kv_table_name(engine: Any) -> str:
    """UI2-KV: name of the engine's KV backing table (``_KV_TABLE``).

    Read from the engine (or its class) so a rename follows; the literal is
    only a fallback for fakes. Advisory: the table stays visible and
    accessible exactly like any other table.
    """
    name = getattr(engine, "_KV_TABLE", None)
    return name if isinstance(name, str) and name else _KV_TABLE_FALLBACK


def _table_entry(engine: Any, principal: Any, table: str, admin: bool,
                 readable: ReadCheck, visible: Callable[[str], set],
                 with_counts: bool) -> Optional[Dict[str, Any]]:
    try:
        schema = engine.get_schema(table) or {}
    except Exception:
        return None
    cols = _visible_cols(engine, principal, table)
    colset = set(cols)
    opts = _column_options(engine, table)
    cons = _constraints(engine, table)
    uniques = [list(c.columns) for c in cons if _ctype(c) == "unique"]
    pks = [list(c.columns) for c in cons if _ctype(c) == "primary_key"]

    fks: Dict[str, Dict[str, Any]] = {}
    for c in cons:
        if _ctype(c) != "foreign_key":
            continue
        ref = getattr(c, "referenced_table", "") or ""
        src = list(getattr(c, "referencing_columns", None) or c.columns or [])
        dst = list(getattr(c, "referenced_columns", None) or [])
        if not ref or not readable(ref):
            continue  # never name a table the principal cannot read
        ref_cols = visible(ref)
        for i, col in enumerate(src):
            tgt = dst[i] if i < len(dst) else None
            # Every cross-table column reference must be visible too.
            if col in colset and tgt is not None and tgt in ref_cols:
                fks[col] = {"table": ref, "column": tgt}

    ann_t = _clean_annotation(_annotation(engine, table), _TABLE_ANN_FIELDS)
    columns: List[Dict[str, Any]] = []
    for col in cols:
        o = opts.get(col, {}) if isinstance(opts.get(col), dict) else {}
        nn = bool(o.get("not_null"))
        pk = (any(p == [col] for p in pks)
              or (nn and any(u == [col] for u in uniques)) or bool(o.get("primary_key")))
        columns.append({
            "name": col,
            "type": _type_name(schema[col]),
            "nullable": (not nn) and not pk and bool(o.get("nullable", not nn)),
            "pk": pk,
            "unique": pk or any(u == [col] for u in uniques),
            "fk": fks.get(col),
            "indexed": False,
            "annotation": _clean_annotation(_annotation(engine, table, col),
                                            _COLUMN_ANN_FIELDS),
        })
    indexes = [i for i in _indexes(engine, table) if set(i["columns"]) <= colset]
    for u in cons:
        if _ctype(u) == "unique" and set(u.columns) <= colset:
            indexes.append({"name": str(u.name), "columns": list(u.columns),
                            "unique": True, "kind": "unique_constraint"})
    first = {i["columns"][0] for i in indexes if i["columns"]}
    for c in columns:
        c["indexed"] = c["name"] in first
    try:
        eng = str(engine.get_table_engine(table))
    except Exception:
        eng = None
    kv = table == kv_table_name(engine)
    return {"name": table, "engine": eng, "annotation": ann_t,
            "system": kv, "backing": "kv" if kv else None,
            "row_count_estimate": (_row_count(engine, table, admin)
                                   if with_counts else None),
            "columns": columns,
            "indexes": sorted(indexes, key=lambda i: i["name"])}


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def build_dictionary(engine: Any, principal: Any,
                     include_row_counts: bool = False) -> Dict[str, Any]:
    """Assemble the data dictionary visible to ``principal``.

    Merges catalog schema, engine type, nullable/PK/unique/FK/index facts,
    UI2-1a annotations and a metadata row-count estimate. Tables the principal
    cannot read are omitted; invisible columns are dropped. Never reads rows
    and masks nothing by itself (no values are included).

    Args:
        engine: A ``DatabaseEngine`` (or a fake with the same metadata API).
        principal: The caller's ``Principal``, or ``None`` for trusted.
        include_row_counts: Opt-in row-count estimate via ``get_table_stats``.
            Off by default because on memory storage that call scans every
            row of every table (O(total rows) per build); the gateway's own
            count is a ``SELECT COUNT(*)``, i.e. a data read this module
            refuses to make. When off, ``row_count_estimate`` is ``None``.

    Returns:
        ``{"tables": [...], "is_admin": bool}`` sorted by table name.
    """
    admin = is_admin(engine, principal)
    try:
        names = sorted(str(t) for t in engine.list_tables())
    except Exception:
        names = []
    cache: Dict[str, bool] = {}

    def readable(t: str) -> bool:
        if t not in cache:
            cache[t] = t in names and _can_read(engine, principal, t)
        return cache[t]

    vcache: Dict[str, set] = {}

    def visible(t: str) -> set:
        if t not in vcache:
            vcache[t] = set(_visible_cols(engine, principal, t)) if readable(t) else set()
        return vcache[t]

    tables = []
    for t in names:
        if t.startswith("__") or not readable(t):
            continue
        entry = _table_entry(engine, principal, t, admin, readable, visible,
                             include_row_counts)
        if entry is not None:
            tables.append(entry)
    return {"tables": tables, "is_admin": admin}


# Heuristic rules: (label, regex over normalised name, suggestion, confidence).
_PII_RULES: List[Tuple[str, str, str, str]] = [
    ("password/secret/token", r"(^|_)(pass(word|wd)?|pwd|pin|secret|token|api_?key|"
     r"private_?key|credential[s]?|salt|hash(ed)?_?pw)($|_)", "confidential", "medium"),
    ("email", r"(^|_)e_?mail(_?addr(ess)?)?($|_)", "pii", "medium"),
    ("phone", r"(^|_)(phone|mobile|cell|tel|telephone|fax|msisdn)(_?(no|num|number))?($|_)",
     "pii", "medium"),
    ("ssn/national id", r"(^|_)(ssn|social_?security(_?(no|num|number))?|national_?id|"
     r"nin|tax_?id|tin|sin)($|_)", "pii", "medium"),
    ("passport", r"(^|_)passport(_?(no|num|number))?($|_)", "pii", "medium"),
    ("date of birth", r"(^|_)(dob|birth_?date|date_?of_?birth|birth(day)?)($|_)",
     "pii", "medium"),
    ("address", r"(^|_)(address|addr|street|zip(_?code)?|postcode|postal_?code)($|_)",
     "pii", "low"),
    ("ip address", r"(^|_)(ip|ip_?addr(ess)?|ipv4|ipv6|client_?ip|remote_?addr)($|_)",
     "pii", "low"),
    ("card/pan/iban", r"(^|_)(card_?(no|num|number)?|credit_?card|cc_?num(ber)?|pan|iban|"
     r"cvv|cvc|account_?(no|num|number)|bank_?account)($|_)", "pii", "medium"),
    ("name part", r"(^|_)(first_?name|last_?name|full_?name|surname|given_?name|"
     r"family_?name|middle_?name|maiden_?name|fname|lname|name|user_?name|login)($|_)",
     "pii", "low"),
    ("user agent", r"(^|_)user_?agent($|_)", "pii", "low"),
]
# Stems so strongly PII that a *_id/*_count/*_type suffix does not neutralise them.
_NEUTRAL_SUFFIX = re.compile(r"_(id|count|type)$")
_STRONG_STEM = re.compile(r"^(ssn|passport|passport_no|email|e_mail|password|passwd)$")
# *_name columns that name a system object, not a person (table_name, file_name...).
_METADATA_NAME = re.compile(
    r"(^|_)(table|file|column|col|index|idx|host|server|db|database|schema|product|"
    r"display|company|org|organisation|organization|brand|app|application|service|"
    r"field|key|bucket|queue|topic|event|metric|tag|class|module|package|domain)_name$")
_COMPILED = [(lbl, re.compile(rx), s, c) for lbl, rx, s, c in _PII_RULES]


def _normalise(name: str) -> str:
    s = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name)
    s = re.sub(r"[^a-z0-9]+", "_", s.lower())
    return s.strip("_")


def suggest_classification(column_name: str, type: Any = None,
                           annotation: Optional[Dict[str, Any]] = None
                           ) -> Optional[Dict[str, str]]:
    """Suggest a classification from the column NAME only.

    Never reads data and never applies anything; the UI pre-fills a form the
    owner confirms. ``type`` is accepted for the contract but only used to
    keep the decision deterministic (it never upgrades confidence).

    Args:
        column_name: Column name (camelCase / kebab / snake accepted).
        type: Column type (unused beyond the signature contract).
        annotation: Existing column annotation; when it already carries a
            classification no suggestion is made.

    Returns:
        ``{"suggestion", "reason", "confidence"}`` with confidence
        ``low``/``medium``, or ``None`` when no rule matches.
    """
    if isinstance(annotation, dict) and annotation.get("classification") in CLASSIFICATIONS:
        return None
    if not isinstance(column_name, str) or not column_name:
        return None
    norm = _normalise(column_name)
    m = _NEUTRAL_SUFFIX.search(norm)
    if m and norm != m.group(1):
        # address_id, token_count, card_type: a key/counter/enum, not the
        # value itself, unless the stem alone is strongly PII (ssn_type...).
        if not _STRONG_STEM.match(norm[:m.start()]):
            return None
    if _METADATA_NAME.search(norm):
        return None
    for label, rx, sugg, conf in _COMPILED:
        if rx.search(norm):
            return {"suggestion": sugg, "reason": f"{label}-like column name",
                    "confidence": conf}
    return None


def _sensitive_access(principal: Any, admin: bool, table_ann: Dict[str, Any]) -> bool:
    if admin:
        return True
    user = getattr(principal, "user", None)
    return user is not None and user in (table_ann.get("owner"), table_ann.get("steward"))


def describe_for_agent(engine: Any, principal: Any,
                       dictionary: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Compact, versioned (``schema_version: 1``) catalog export for agents.

    Contains tables, columns, types, descriptions, tags, classification,
    pk/fk and an allowed-ops hint, filtered to what ``principal`` may read.
    Descriptions of pii/confidential columns (and of pii/confidential
    tables) are omitted unless the caller is admin or the table's annotation
    owner/steward. No sample values ever. Output is deterministic (sorted).

    Args:
        engine: Engine used for the dictionary and the admin check.
        principal: Caller ``Principal`` or ``None`` (trusted).
        dictionary: Pre-built ``build_dictionary`` result for the same
            principal (avoids a second metadata pass).

    Returns:
        ``{"schema_version": 1, "tables": [...]}``.
    """
    admin = is_admin(engine, principal)
    d = dictionary if dictionary is not None else build_dictionary(engine, principal)
    tables = []
    for t in d.get("tables", []):
        ann = t.get("annotation") or {}
        access = _sensitive_access(principal, admin, ann)
        t_cls = ann.get("classification")
        cols = []
        for c in t.get("columns", []):
            ca = c.get("annotation") or {}
            cls = ca.get("classification")
            desc = ca.get("description")
            if cls in SENSITIVE and not access:
                desc = None
            col: Dict[str, Any] = {"name": c["name"], "type": c["type"],
                                   "nullable": bool(c.get("nullable")),
                                   "pk": bool(c.get("pk")), "unique": bool(c.get("unique")),
                                   "description": desc, "tags": list(ca.get("tags") or []),
                                   "classification": cls}
            if c.get("fk"):
                col["fk"] = {"table": c["fk"]["table"], "column": c["fk"].get("column")}
            cols.append(col)
        tdesc = ann.get("description")
        if t_cls in SENSITIVE and not access:
            tdesc = None
        tables.append({
            "name": t["name"], "engine": t.get("engine"),
            "description": tdesc, "tags": list(ann.get("tags") or []),
            "classification": t_cls,
            "primary_key": [c["name"] for c in cols if c["pk"]],
            "columns": cols,
            "allowed_ops": ["read", "write"] if admin else ["read"],
        })
    return {"schema_version": SCHEMA_VERSION, "tables": tables}
