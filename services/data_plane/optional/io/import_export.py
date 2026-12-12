"""CSV and JSON Lines import/export for DatabaseEngine tables.

Imports are all-or-nothing: every line is parsed and type-converted first, then
rows are inserted inside one transaction (through the facade, so constraints,
triggers and indexes apply) and rolled back on the first failure.

CSV conventions:
    - First line is the header (column names; must all exist in the table).
    - NULL is written/read as ``\\N`` (configurable), so it differs from ''.
      Text starting with a backslash gets one extra leading backslash, so the
      literal string ``\\N`` round-trips as text.
    - A UTF-8 BOM is accepted; header names are stripped of surrounding spaces.
    - Values are converted with the table's schema types; bool accepts
      true/false/1/0/yes/no; list/dict columns hold JSON; bytes hold base64.
JSONL: one JSON object per line; bytes are encoded as {"$bytes": "<base64>"}.
"""

import base64
import csv
import json
from typing import Any, Callable, Dict, Iterator, List, Optional

NULL_MARKER = '\\N'


class DataImportError(ValueError):
    """An import was rejected; nothing was written. ``line`` is 1-based."""

    def __init__(self, message: str, line: Optional[int] = None):
        self.line = line
        super().__init__(f"line {line}: {message}" if line else message)


def _schema(db: Any, table: str) -> Dict[str, type]:
    if table not in db.list_tables():
        raise KeyError(f"Unknown table: {table}")
    raw = db._registry.catalog.get_schema(table)
    hide = getattr(db, '_sec_write_hidden', None)
    hidden = hide(table) if hide is not None else frozenset()  # SEC-WRITE-VIS
    return {c: db._resolve_type(t) for c, t in raw.items() if c not in hidden}


def _to_text(value: Any, null: str) -> str:
    if value is None:
        return null
    if isinstance(value, str) and value.startswith('\\'):
        return '\\' + value  # escape: '\N' (text) is written as '\\N', never as NULL
    if isinstance(value, bool):
        return 'true' if value else 'false'
    if isinstance(value, (bytes, bytearray)):
        return base64.b64encode(bytes(value)).decode('ascii')
    if isinstance(value, (list, dict)):
        return json.dumps(value, sort_keys=True)
    return str(value)


def _from_text(text: str, typ: type, null: str) -> Any:
    if text == null:
        return None
    if typ is str:
        return text[1:] if text.startswith('\\\\') else text
    if typ is bool:
        low = text.strip().lower()
        if low in ('true', '1', 'yes', 't', 'y'):
            return True
        if low in ('false', '0', 'no', 'f', 'n'):
            return False
        raise ValueError(f"not a boolean: {text!r}")
    if typ is int:
        return int(text)
    if typ is float:
        return float(text)
    if typ is bytes:
        return base64.b64decode(text, validate=True)
    if typ in (list, dict):
        value = json.loads(text)
        if not isinstance(value, typ):
            raise ValueError(f"expected JSON {typ.__name__}, got {type(value).__name__}")
        return value
    return text


def _rows_for_export(db: Any, table: str, where: Optional[Any]) -> List[Dict[str, Any]]:
    return db.select(table, where)


def export_csv(db: Any, table: str, path: str, where: Optional[Any] = None,
               null: str = NULL_MARKER) -> int:
    """Write ``table`` (optionally filtered by ``where``) to ``path`` as CSV.

    Returns:
        Number of rows written.
    """
    columns = list(_schema(db, table).keys())
    rows = _rows_for_export(db, table, where)
    with open(path, 'w', newline='', encoding='utf-8') as f:
        w = csv.writer(f)
        w.writerow(columns)
        for r in rows:
            w.writerow([_to_text(r.get(c), null) for c in columns])
    return len(rows)


def _json_default(value: Any) -> Any:
    if isinstance(value, (bytes, bytearray)):
        return {'$bytes': base64.b64encode(bytes(value)).decode('ascii')}
    raise TypeError(f"Cannot export value of type {type(value).__name__}")


def _decode_bytes_cols(row: Dict[str, Any], schema: Dict[str, type]) -> Dict[str, Any]:
    """Decode {"$bytes": b64} only in bytes columns (a dict column may hold that shape)."""
    out = dict(row)
    for col, val in row.items():
        if schema.get(col) is bytes and isinstance(val, dict) and set(val) == {'$bytes'}:
            out[col] = base64.b64decode(val['$bytes'], validate=True)
    return out


def export_jsonl(db: Any, table: str, path: str, where: Optional[Any] = None) -> int:
    """Write ``table`` to ``path`` as JSON Lines. Returns rows written."""
    _schema(db, table)
    rows = _rows_for_export(db, table, where)
    with open(path, 'w', encoding='utf-8') as f:
        for r in rows:
            clean = {k: v for k, v in r.items() if not (k.startswith('__') and k.endswith('__'))}
            f.write(json.dumps(clean, default=_json_default, sort_keys=True) + '\n')
    return len(rows)


def _insert_all(db: Any, table: str, rows: Iterator[tuple],
                batch_size: Optional[int] = None) -> int:
    """Insert (line_no, row) pairs.

    ``batch_size=None``: one transaction for the whole input (all-or-nothing).
    ``batch_size=N``: rows are streamed and committed every N rows, so memory
    stays bounded; on failure the current batch is rolled back, earlier batches
    stay committed, and the error reports how many rows were committed.
    """
    if batch_size is not None and batch_size < 1:
        raise ValueError("batch_size must be >= 1")
    has_txn = bool(getattr(db._registry, 'txn', None))
    committed = 0
    pending = 0
    txn = db.begin_transaction() if has_txn else None
    try:
        for line_no, row in rows:
            try:
                db.insert(table, row, txn_id=txn)
            except Exception as exc:
                where = f" ({committed} row(s) already committed)" if batch_size else ""
                raise DataImportError(f"{type(exc).__name__}: {exc}{where}", line_no) from exc
            pending += 1
            if batch_size and pending >= batch_size:
                if txn is not None:
                    db.commit_transaction(txn)
                    txn = db.begin_transaction()
                committed += pending
                pending = 0
    except Exception as exc:
        if txn is not None:
            db.rollback_transaction(txn)
        if batch_size and isinstance(exc, DataImportError) and committed and \
                "already committed" not in str(exc):
            exc.args = (f"{exc.args[0]} ({committed} row(s) already committed)",)
        raise
    if txn is not None:
        db.commit_transaction(txn)
    return committed + pending


def _csv_rows(table: str, schema: Dict[str, type], path: str, null: str) -> Iterator[tuple]:
    with open(path, newline='', encoding='utf-8-sig') as f:  # tolerate a BOM (Excel)
        reader = csv.reader(f)
        header = next(reader, None)
        if not header:
            raise DataImportError("empty file (no header)")
        header = [h.strip() for h in header]
        unknown = [h for h in header if h not in schema]
        if unknown:
            raise DataImportError(f"unknown column(s) {unknown} for table '{table}'", 1)
        if len(set(header)) != len(header):
            raise DataImportError("duplicate column in header", 1)
        for values in reader:
            line_no = reader.line_num
            if not values:
                continue
            if len(values) != len(header):
                raise DataImportError(f"expected {len(header)} fields, got {len(values)}", line_no)
            row = {}
            for col, text in zip(header, values):
                try:
                    row[col] = _from_text(text, schema[col], null)
                except Exception as exc:
                    raise DataImportError(f"column '{col}': {exc}", line_no) from exc
            yield line_no, row


def _jsonl_rows(schema: Dict[str, type], path: str) -> Iterator[tuple]:
    with open(path, encoding='utf-8-sig') as f:
        for line_no, line in enumerate(f, 1):
            if not line.strip():
                continue
            try:
                row = json.loads(line)
            except json.JSONDecodeError as exc:
                raise DataImportError(f"invalid JSON: {exc.msg}", line_no) from exc
            if not isinstance(row, dict):
                raise DataImportError("each line must be a JSON object", line_no)
            unknown = [k for k in row if k not in schema]
            if unknown:
                raise DataImportError(f"unknown column(s) {unknown}", line_no)
            try:
                row = _decode_bytes_cols(row, schema)
            except Exception as exc:
                raise DataImportError(f"bad $bytes value: {exc}", line_no) from exc
            yield line_no, row


def import_csv(db: Any, table: str, path: str, null: str = NULL_MARKER,
               batch_size: Optional[int] = None) -> int:
    """Load a CSV file (with header) into an existing table.

    Default is all-or-nothing: the whole file is parsed and checked first, then
    inserted in one transaction. With ``batch_size=N`` the file is streamed and
    committed every N rows (bounded memory, partial import on failure).

    Returns:
        Number of rows inserted.

    Raises:
        DataImportError: on a parse/convert/insert error.
    """
    schema = _schema(db, table)
    rows = _csv_rows(table, schema, path, null)
    if batch_size is None:
        rows = iter(list(rows))  # parse everything before writing anything
    return _insert_all(db, table, rows, batch_size)


def import_jsonl(db: Any, table: str, path: str, batch_size: Optional[int] = None) -> int:
    """Load a JSON Lines file into an existing table (see :func:`import_csv`)."""
    schema = _schema(db, table)
    rows = _jsonl_rows(schema, path)
    if batch_size is None:
        rows = iter(list(rows))
    return _insert_all(db, table, rows, batch_size)
