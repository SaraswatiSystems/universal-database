"""Simple CLI for the in-process database engine.

JSON output (one-shot commands and shell values) uses one shared encoder,
:func:`_dumps`: ``datetime``/``date``/``time`` become ISO-8601 strings,
``bytes`` become **base64** strings, ``Decimal`` becomes a string, sets become
lists and SQL NULL / ``None`` becomes ``null``.

The interactive shell prints row results as a table with column headers,
buffers ``sql`` input until a terminating ``;`` (outside quotes/comments),
and tracks one current transaction started with ``sql BEGIN`` or ``tx-begin``.
"""

import argparse
import base64
import datetime as _dt
import decimal
import json
import os
import stat
import sys

from engine.database_engine import DatabaseEngine


_TYPE_MAP = {
    "int": int, "integer": int,
    "float": float, "double": float,
    "str": str, "string": str, "text": str,
    "bool": bool, "boolean": bool,
    "bytes": bytes, "blob": bytes,
    "list": list, "array": list,
    "dict": dict, "object": dict, "json": dict,
}


STORAGE_CHOICES = ("memory", "file", "lsm", "btree")  # matches main.py --storage-type


def _json_default(obj):
    """``json.dumps`` default hook shared by every CLI output path."""
    if isinstance(obj, (_dt.datetime, _dt.date, _dt.time)):
        return obj.isoformat()
    if isinstance(obj, (bytes, bytearray, memoryview)):
        return base64.b64encode(bytes(obj)).decode("ascii")
    if isinstance(obj, decimal.Decimal):
        return str(obj)
    if isinstance(obj, (set, frozenset, tuple)):
        return list(obj)
    return str(obj)


def _dumps(obj, **kwargs) -> str:
    """Serialize ``obj`` to JSON with the shared CLI encoder."""
    return json.dumps(obj, default=_json_default, **kwargs)


def _cell(value) -> str:
    """Render one value for table output."""
    if value is None:
        return "null"
    if isinstance(value, str):
        return value
    if isinstance(value, (_dt.datetime, _dt.date, _dt.time)):
        return value.isoformat()
    return _dumps(value)


def _print_rows(rows) -> None:
    """Print a list of row dicts as a table with column headers."""
    if not isinstance(rows, list):
        print(_dumps(rows))
        return
    if rows and not all(isinstance(r, dict) for r in rows):
        for r in rows:
            print(_dumps(r))
        print(f"({len(rows)} row(s))")
        return
    cols = []
    for r in rows:
        for k in r:
            if k not in cols:
                cols.append(k)
    if cols:
        body = [[_cell(r.get(c)) for c in cols] for r in rows]
        widths = [max([len(str(c))] + [len(b[i]) for b in body])
                  for i, c in enumerate(cols)]
        print(" | ".join(str(c).ljust(w) for c, w in zip(cols, widths)).rstrip())
        print("-+-".join("-" * w for w in widths))
        for b in body:
            print(" | ".join(v.ljust(w) for v, w in zip(b, widths)).rstrip())
    print(f"({len(rows)} row(s))")


def _parse_json(value):
    """Parse ``value`` as JSON.

    Raises:
        ValueError: on invalid JSON (not SystemExit, so the shell and the
            ``.dbrc`` loader survive a bad line; AUD16-7).
    """
    try:
        return json.loads(value)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Invalid JSON: {exc}") from None


def _split_two_json(text: str):
    """Parse two whitespace-separated JSON values from ``text`` (AUD16-8).

    Uses ``JSONDecoder.raw_decode`` so values may contain spaces.

    Raises:
        ValueError: if ``text`` is not exactly two JSON values.
    """
    dec = json.JSONDecoder()
    text = text.strip()
    try:
        first, end = dec.raw_decode(text)
        rest = text[end:].lstrip()
        if not rest:
            raise ValueError("update <table> <query-json> <updates-json>")
        second, end2 = dec.raw_decode(rest)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Invalid JSON: {exc}") from None
    if rest[end2:].strip():
        raise ValueError("update: unexpected text after the updates JSON")
    return first, second


def _resolve_schema(raw_schema: dict) -> dict:
    """Convert JSON schema string type names to Python types.

    ``{"id": "int", "name": "str"}`` -> ``{"id": int, "name": str}``
    """
    if not isinstance(raw_schema, dict):
        raise ValueError("schema must be a JSON object mapping column names to types")
    resolved = {}
    for col, typ in raw_schema.items():
        if isinstance(typ, str):
            if typ.lower() not in _TYPE_MAP:
                raise ValueError(
                    f"unknown type {typ!r} for column {col!r}; expected one of: "
                    + ", ".join(sorted(_TYPE_MAP)))
            resolved[col] = _TYPE_MAP[typ.lower()]
        else:
            resolved[col] = typ
    return resolved


def main():
    parser = argparse.ArgumentParser(description="Universal DB CLI")
    parser.add_argument("--data-dir", default=os.environ.get("DB_DATA_DIR"),
                        help="Durable file storage directory (env DB_DATA_DIR). "
                             "Without it the database is in-memory and one-shot writes are lost.")
    parser.add_argument("--storage", choices=STORAGE_CHOICES, default=None,
                        help="Storage engine (same choices as main.py --storage-type). "
                             "Default: file with --data-dir, else memory. "
                             "Non-memory engines require --data-dir.")
    subparsers = parser.add_subparsers(dest="command", required=True)

    create_cmd = subparsers.add_parser("create-table")
    create_cmd.add_argument("name")
    create_cmd.add_argument("schema", help="JSON schema mapping")

    insert_cmd = subparsers.add_parser("insert")
    insert_cmd.add_argument("table")
    insert_cmd.add_argument("record", help="JSON record")

    select_cmd = subparsers.add_parser("select")
    select_cmd.add_argument("table")
    select_cmd.add_argument("query", nargs="?", default="null", help="JSON query")

    update_cmd = subparsers.add_parser("update")
    update_cmd.add_argument("table")
    update_cmd.add_argument("query", help="JSON query")
    update_cmd.add_argument("updates", help="JSON updates")

    delete_cmd = subparsers.add_parser("delete")
    delete_cmd.add_argument("table")
    delete_cmd.add_argument("query", help="JSON query")

    sql_cmd = subparsers.add_parser("sql")
    sql_cmd.add_argument("query", help="SQL statement")

    import_cmd = subparsers.add_parser("import", help="Load CSV/JSONL into an existing table")
    import_cmd.add_argument("table")
    import_cmd.add_argument("path")
    import_cmd.add_argument("--format", choices=["csv", "jsonl"], default=None,
                            help="Default: from the file extension")
    import_cmd.add_argument("--batch-size", type=int, default=None,
                            help="Stream and commit every N rows (default: all-or-nothing)")

    export_cmd = subparsers.add_parser("export", help="Write a table to CSV/JSONL")
    export_cmd.add_argument("table")
    export_cmd.add_argument("path")
    export_cmd.add_argument("--format", choices=["csv", "jsonl"], default=None)

    subparsers.add_parser("shell")

    args = parser.parse_args()
    storage = args.storage or ("file" if args.data_dir else "memory")
    if storage != "memory" and not args.data_dir:
        parser.error(f"--storage {storage} requires --data-dir (or DB_DATA_DIR)")
    if storage == "memory" and args.data_dir:
        parser.error("--storage memory cannot be combined with --data-dir")
    if args.data_dir:
        try:
            db = DatabaseEngine(storage_type=storage, data_dir=args.data_dir,
                                enable_constraints=True, enable_query=True,
                                enable_schema_evolution=True)
        except Exception as exc:  # AUD16-15: one-line error, no traceback
            print(f"error: cannot open database at {args.data_dir!r}: "
                  f"{type(exc).__name__}: {exc}", file=sys.stderr)
            sys.exit(1)
    else:
        db = DatabaseEngine()
        if args.command in ("create-table", "insert", "update", "delete", "import", "sql"):
            print("warning: no --data-dir/DB_DATA_DIR; using an in-memory database, "
                  "changes are discarded on exit", file=sys.stderr)
    try:
        _run_command(db, args)
    except (KeyError, ValueError, TypeError, RuntimeError, NotImplementedError, OSError) as exc:
        msg = exc.args[0] if isinstance(exc, KeyError) and exc.args else exc
        print(f"error: {type(exc).__name__}: {msg}", file=sys.stderr)
        sys.exit(1)
    finally:
        if hasattr(db, 'close'):
            db.close()


def _io_format(args) -> str:
    if args.format:
        return args.format
    return 'jsonl' if args.path.lower().endswith(('.jsonl', '.ndjson')) else 'csv'


def _run_command(db, args) -> None:
    """Execute one parsed CLI command against ``db``."""

    if args.command == "create-table":
        schema = _resolve_schema(_parse_json(args.schema))
        db.create_table(args.name, schema)
        print("ok")
    elif args.command == "insert":
        record = _parse_json(args.record)
        db.insert(args.table, record)
        print("ok")
    elif args.command == "select":
        query = _parse_json(args.query)
        rows = db.select(args.table, query)
        print(_dumps(rows))
    elif args.command == "update":
        query = _parse_json(args.query)
        updates = _parse_json(args.updates)
        count = db.update(args.table, query, updates)
        print(count)
    elif args.command == "delete":
        query = _parse_json(args.query)
        count = db.delete(args.table, query)
        print(count)
    elif args.command == "sql":
        print(_dumps(db.execute_sql(args.query)))
    elif args.command in ("import", "export"):
        from services.data_plane.optional.io import (
            export_csv, export_jsonl, import_csv, import_jsonl)
        fmt = _io_format(args)
        if args.command == "import":
            fn = import_csv if fmt == 'csv' else import_jsonl
            print(fn(db, args.table, args.path, batch_size=args.batch_size))
        else:
            fn = export_csv if fmt == 'csv' else export_jsonl
            print(fn(db, args.table, args.path))
    elif args.command == "shell":
        run_shell(db)


def _load_init_file(db, path=None):
    """Load and execute commands from init file (like SQLite ~/.sqliterc).

    Every non-blank, non-``#`` line is executed as a shell command with the
    same privileges as typed input (no filtering).  Because of that the file
    is skipped, with a warning on stderr, when it is group- or
    world-writable.

    Args:
        db: DatabaseEngine instance.
        path: Path to init file.  Defaults to ``~/.dbrc``.

    Returns:
        Number of commands executed.
    """
    if path is None:
        path = os.path.expanduser("~/.dbrc")
    if not os.path.isfile(path):
        return 0
    mode = os.stat(path).st_mode
    if mode & (stat.S_IWGRP | stat.S_IWOTH):
        print(f"warning: skipping init file {path}: it is group/world-writable "
              f"(chmod go-w to enable it)", file=sys.stderr)
        return 0
    executed = 0
    with open(path) as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            _execute_shell_command(db, line)
            executed += 1
    return executed


class ShellSession:
    """Per-shell state: the currently open transaction, if any."""

    def __init__(self) -> None:
        self.txn = None


_TXN_BEGIN = ("BEGIN", "BEGIN TRANSACTION", "BEGIN WORK", "START TRANSACTION")
_TXN_COMMIT = ("COMMIT", "COMMIT TRANSACTION", "COMMIT WORK", "END", "END TRANSACTION")
_TXN_ROLLBACK = ("ROLLBACK", "ROLLBACK TRANSACTION", "ROLLBACK WORK", "ABORT")


def _schema_hint(db, table) -> str:
    try:
        schema = db.get_schema(table)
    except Exception:
        return ""
    if not schema:
        return ""
    cols = ", ".join(f"{c}: {getattr(t, '__name__', t)}" for c, t in schema.items())
    return f" (table '{table}' schema: {{{cols}}})"


def _begin_txn(db, session, iso=None) -> None:
    if session.txn is not None:
        raise ValueError(f"transaction {session.txn} already open; COMMIT or ROLLBACK first")
    session.txn = db.begin_transaction(iso) if iso is not None else db.begin_transaction()
    print(f"BEGIN {session.txn}")


def _end_txn(db, session, commit: bool, txn_id=None) -> None:
    tid = txn_id or session.txn
    if tid is None:
        raise ValueError("no transaction in progress")
    try:
        if commit:
            db.commit_transaction(tid)
        else:
            db.rollback_transaction(tid)
    finally:
        if tid == session.txn:
            session.txn = None
    print("COMMIT" if commit else "ROLLBACK")


def _execute_shell_command(db, line, session=None):
    """Execute a single shell command line against the database.

    ``session`` (a :class:`ShellSession`) carries the open transaction; when
    one is open, ``sql`` and ``insert`` run inside it.
    """
    if session is None:
        session = ShellSession()
    parts = line.split(maxsplit=2)
    cmd = parts[0]
    try:
        if cmd in ("create-table", "insert", "update", "delete"):
            if getattr(db, "_read_only", False):
                print("Error: database is in read-only mode")
                return
        if cmd == "create-table" and len(parts) == 3:
            name, schema_json = parts[1], parts[2]
            schema = _resolve_schema(_parse_json(schema_json))
            db.create_table(name, schema)
            print("ok")
        elif cmd == "insert" and len(parts) == 3:
            table, record_json = parts[1], parts[2]
            try:
                if session.txn is not None:
                    db.insert(table, _parse_json(record_json), txn_id=session.txn)
                else:
                    db.insert(table, _parse_json(record_json))
            except ValueError as exc:
                if "missing" in str(exc).lower():
                    raise ValueError(f"{exc}{_schema_hint(db, table)}") from exc
                raise
            print("ok")
        elif cmd == "select":
            if len(parts) == 2:
                table = parts[1]
                _print_rows(db.select(table, None))
            elif len(parts) == 3:
                table, query_json = parts[1], parts[2]
                _print_rows(db.select(table, _parse_json(query_json)))
            else:
                raise ValueError("select <table> [query-json]")
        elif cmd == "update" and len(parts) == 3:
            table = parts[1]
            query, updates = _split_two_json(parts[2])
            count = db.update(table, query, updates)
            print(count)
        elif cmd == "delete" and len(parts) == 3:
            table, query_json = parts[1], parts[2]
            count = db.delete(table, _parse_json(query_json))
            print(count)
        elif cmd == "ts-write" and len(parts) >= 3:
            args = parts[1] if len(parts) == 2 else parts[1] + " " + parts[2]
            ts_parts = args.split()
            metric = ts_parts[0]
            timestamp = float(ts_parts[1])
            value = float(ts_parts[2])
            tags = None
            if len(ts_parts) > 3:
                tags = _parse_json(" ".join(ts_parts[3:]))
            db.ts_write_point(metric, timestamp, value, tags)
            print("ok")
        elif cmd == "ts-read" and len(parts) >= 3:
            args = parts[1] + " " + parts[2] if len(parts) == 3 else parts[1]
            ts_parts = args.split()
            metric = ts_parts[0]
            start_t = float(ts_parts[1])
            end_t = float(ts_parts[2])
            rows = db.ts_read_range(metric, start_t, end_t)
            print(_dumps(rows))
        elif cmd == "ts-latest" and len(parts) >= 2:
            ts_parts = line.split()
            metric = ts_parts[1]
            n = int(ts_parts[2]) if len(ts_parts) > 2 else 10
            rows = db.ts_read_latest(metric, n)
            print(_dumps(rows))
        elif cmd == "ts-agg" and len(parts) >= 3:
            args = parts[1] + " " + parts[2] if len(parts) == 3 else parts[1]
            ts_parts = args.split()
            metric = ts_parts[0]
            start_t = float(ts_parts[1])
            end_t = float(ts_parts[2])
            agg = ts_parts[3] if len(ts_parts) > 3 else "avg"
            result = db.ts_aggregate(metric, start_t, end_t, agg)
            print(result)
        elif cmd == "ts-metrics":
            metrics = db.ts_list_metrics()
            print(_dumps(metrics))
        elif cmd == "ts-stats":
            stats = db.ts_stats()
            print(_dumps(stats))
        elif cmd == "ts-bench" and len(parts) >= 2:
            count = int(parts[1])
            import time as _time
            base_ts = _time.time() - count
            t0 = _time.monotonic()
            for i in range(count):
                db.ts_write_point("bench_metric", base_ts + i, float(i))
            elapsed = _time.monotonic() - t0
            rate = count / elapsed if elapsed > 0 else 0
            print(f"Wrote {count} points in {elapsed:.3f}s ({rate:.0f} pts/sec)")
            t0 = _time.monotonic()
            rows = db.ts_read_range("bench_metric", base_ts, base_ts + count)
            elapsed = _time.monotonic() - t0
            scan_rate = len(rows) / elapsed if elapsed > 0 else 0
            print(f"Read {len(rows)} points in {elapsed:.3f}s ({scan_rate:.0f} pts/sec)")
            t0 = _time.monotonic()
            result = db.ts_aggregate("bench_metric", base_ts, base_ts + count, "avg")
            elapsed = _time.monotonic() - t0
            print(f"Aggregate avg={result} in {elapsed:.6f}s")

        # ── SQL ────────────────────────────────────────────────────────────
        elif cmd == "sql":
            query = _strip_sql_comments(line[4:]).strip()  # everything after "sql "
            if not query:
                raise ValueError("sql <query>")
            norm = " ".join(query.rstrip().rstrip(";").split()).upper()
            if norm in _TXN_BEGIN:
                _begin_txn(db, session)
            elif norm in _TXN_COMMIT:
                _end_txn(db, session, commit=True)
            elif norm in _TXN_ROLLBACK:
                _end_txn(db, session, commit=False)
            else:
                if session.txn is not None:
                    rows = db.execute_sql(query, txn_id=session.txn)
                else:
                    rows = db.execute_sql(query)
                if isinstance(rows, list):
                    _print_rows(rows)
                else:
                    print(_dumps(rows) if isinstance(rows, (dict, int, float, bool)) or rows is None else rows)

        # ── Table management ───────────────────────────────────────────────
        elif cmd == "tables":
            tables = db.list_tables()
            for t in tables:
                print(t)
            print(f"({len(tables)} table(s))")
        elif cmd == "drop-table" and len(parts) >= 2:
            db.drop_table(parts[1])
            print("ok")
        elif cmd == "stats":
            print(_dumps(db.get_stats(), indent=2))
        elif cmd == "table-stats" and len(parts) >= 2:
            print(_dumps(db.get_table_stats(parts[1]), indent=2))

        # ── Index management ───────────────────────────────────────────────
        elif cmd == "create-index":
            # create-index <table> <name> <cols-json> [hash|btree]
            toks = line.split(maxsplit=4)
            if len(toks) < 4:
                raise ValueError("create-index <table> <name> <cols-json> [hash|btree]")
            table, idx_name, cols_json = toks[1], toks[2], toks[3]
            idx_type = toks[4] if len(toks) > 4 else "hash"
            cols = _parse_json(cols_json)
            db.create_index(table, idx_name, cols, idx_type)
            print("ok")
        elif cmd == "find-by-index":
            # find-by-index <table> <idx-name> <key>
            toks = line.split(maxsplit=3)
            if len(toks) < 4:
                raise ValueError("find-by-index <table> <idx-name> <key>")
            table, idx_name, raw_key = toks[1], toks[2], toks[3]
            try:
                key = _parse_json(raw_key)
            except ValueError:
                key = raw_key
            rows = db.find_by_index(table, idx_name, key)
            for row in rows:
                print(_dumps(row))
            print(f"({len(rows)} row(s))")

        # ── Transactions ───────────────────────────────────────────────────
        elif cmd == "tx-begin":
            from services.data_plane.core.transaction.interface import IsolationLevel
            _iso_map = {
                "read_committed": IsolationLevel.READ_COMMITTED,
                "serializable": IsolationLevel.SERIALIZABLE,
                "repeatable_read": IsolationLevel.REPEATABLE_READ,
            }
            iso_name = parts[1].lower() if len(parts) > 1 else "read_committed"
            iso = _iso_map.get(iso_name, IsolationLevel.READ_COMMITTED)
            if session.txn is not None:
                raise ValueError(f"transaction {session.txn} already open")
            session.txn = db.begin_transaction(iso)
            print(session.txn)
        elif cmd == "tx-commit":
            _end_txn(db, session, True, parts[1] if len(parts) > 1 else None)
        elif cmd == "tx-rollback":
            _end_txn(db, session, False, parts[1] if len(parts) > 1 else None)

        # ── Key-Value store ────────────────────────────────────────────────
        elif cmd == "kv-put" and len(parts) >= 3:
            key = parts[1]
            raw_val = line.split(maxsplit=2)[2]
            try:
                value = _parse_json(raw_val)
            except ValueError:
                value = raw_val
            ok = db.kv_put(key, value)
            print("ok" if ok else "error")
        elif cmd == "kv-get" and len(parts) >= 2:
            val = db.kv_get(parts[1])
            print(_dumps(val))
        elif cmd == "kv-delete" and len(parts) >= 2:
            ok = db.kv_delete(parts[1])
            print("ok" if ok else "not-found")
        elif cmd == "kv-keys":
            pattern = parts[1] if len(parts) > 1 else "*"
            keys = db.kv_keys(pattern)
            for k in keys:
                print(k)
            print(f"({len(keys)} key(s))")
        elif cmd == "kv-exists" and len(parts) >= 2:
            print(db.kv_exists(parts[1]))

        # ── Vector index ───────────────────────────────────────────────────
        elif cmd == "vector-add":
            # vector-add <id> <vector-json> [meta-json]
            # Use raw_decode so the vector can contain spaces
            toks = line.split(maxsplit=2)
            if len(toks) < 3:
                raise ValueError("vector-add <id> <vector-json> [meta-json]")
            vid = toks[1]
            rest = toks[2].strip()
            decoder = json.JSONDecoder()
            vec, end_idx = decoder.raw_decode(rest)
            meta = None
            after = rest[end_idx:].strip()
            if after:
                meta = json.loads(after)
            db.vector_add(vid, vec, meta)
            print("ok")
        elif cmd == "vector-search":
            # vector-search <vector-json> [k]
            toks = line.split(maxsplit=1)
            if len(toks) < 2:
                raise ValueError("vector-search <vector-json> [k]")
            rest = toks[1].strip()
            decoder = json.JSONDecoder()
            vec, end_idx = decoder.raw_decode(rest)
            after = rest[end_idx:].strip()
            k = int(after) if after else 10
            results = db.vector_search(vec, k=k)
            for r in results:
                print(_dumps(r))
        elif cmd == "vector-delete" and len(parts) >= 2:
            ok = db.vector_delete(parts[1])
            print("ok" if ok else "not-found")
        elif cmd == "vector-get" and len(parts) >= 2:
            info = db.vector_get(parts[1])
            print(_dumps(info))
        elif cmd == "vector-stats":
            print(_dumps(db.vector_stats()))

        # ── Column-store ───────────────────────────────────────────────────
        elif cmd == "cs-create" and len(parts) >= 3:
            name = parts[1]
            schema_json = line.split(maxsplit=2)[2]
            schema = _parse_json(schema_json)
            db.cs_create_table(name, schema)
            print("ok")
        elif cmd == "cs-insert":
            # cs-insert <table> <records-json>  (records-json = JSON array)
            toks = line.split(maxsplit=2)
            if len(toks) < 3:
                raise ValueError("cs-insert <table> <records-json>")
            table = toks[1]
            records = _parse_json(toks[2])
            if not isinstance(records, list):
                records = [records]
            db.cs_insert_batch(table, records)
            print(f"ok ({len(records)} row(s))")
        elif cmd == "cs-scan":
            # cs-scan <table> [columns-json]
            toks = line.split(maxsplit=2)
            if len(toks) < 2:
                raise ValueError("cs-scan <table> [columns-json]")
            table = toks[1]
            cols = _parse_json(toks[2]) if len(toks) > 2 else None
            rows = db.cs_scan(table, columns=cols)
            for row in rows:
                print(_dumps(row))
            print(f"({len(rows)} row(s))")
        elif cmd == "cs-agg":
            # cs-agg <table> <col> <func> [group_by]
            toks = line.split()
            if len(toks) < 4:
                raise ValueError("cs-agg <table> <col> <func> [group_by]")
            table, col, func = toks[1], toks[2], toks[3]
            group_by = toks[4] if len(toks) > 4 else None
            result = db.cs_aggregate(table, col, func, group_by=group_by)
            print(_dumps(result))
        elif cmd == "cs-tables":
            tables = db.cs_list_tables()
            for t in tables:
                print(t)
            print(f"({len(tables)} column-store table(s))")
        elif cmd == "cs-stats":
            print(_dumps(db.cs_stats()))

        # ── Blob store ─────────────────────────────────────────────────────
        elif cmd == "blob-put":
            # blob-put <id> <data-string>
            toks = line.split(maxsplit=2)
            if len(toks) < 3:
                raise ValueError("blob-put <id> <data>")
            blob_id = toks[1]
            data_bytes = toks[2].encode("utf-8")
            info = db.blob_put(blob_id, data_bytes)
            print(_dumps(info))
        elif cmd == "blob-get" and len(parts) >= 2:
            data = db.blob_get(parts[1])
            if data is None:
                print("not-found")
            else:
                print(data.decode("utf-8", errors="replace"))
        elif cmd == "blob-delete" and len(parts) >= 2:
            ok = db.blob_delete(parts[1])
            print("ok" if ok else "not-found")
        elif cmd == "blob-list":
            prefix = parts[1] if len(parts) > 1 else None
            blobs = db.blob_list(prefix)
            for b in blobs:
                print(b)
            print(f"({len(blobs)} blob(s))")
        elif cmd == "blob-stat" and len(parts) >= 2:
            info = db.blob_stat(parts[1])
            print(_dumps(info))
        elif cmd == "blob-stats":
            print(_dumps(db.blob_stats()))

        # ── Observability ──────────────────────────────────────────────────
        elif cmd == "metrics":
            name = parts[1] if len(parts) > 1 else None
            print(_dumps(db.get_metrics(name), indent=2))
        elif cmd == "cache-stats":
            print(_dumps(db.cache_stats(), indent=2))
        elif cmd == "checkpoint":
            db.checkpoint()
            print("ok")

        # ── Joins ──────────────────────────────────────────────────────────
        elif cmd == "join":
            # join <left> <right> <left-key> [right-key] [inner|left|right] [hash|merge]
            toks = line.split()
            if len(toks) < 4:
                raise ValueError("join <left-table> <right-table> <left-key> [right-key] [inner|left] [hash|merge]")
            left, right, left_key = toks[1], toks[2], toks[3]
            # If next token looks like a column name (no = or /), use as right_key
            pos = 4
            if pos < len(toks) and toks[pos] not in ("inner", "left", "right", "full", "hash", "merge"):
                right_key = toks[pos]
                pos += 1
            else:
                right_key = left_key  # same column name in both tables
            how = toks[pos] if pos < len(toks) else "inner"
            pos += 1
            algo = toks[pos] if pos < len(toks) else "hash"
            rows = db.join(left, right, left_key, right_key, join_type=how, algorithm=algo)
            for row in rows:
                print(_dumps(row))
            print(f"({len(rows)} row(s))")

        # ── Insert-batch & streaming scan ──────────────────────────────────
        elif cmd == "insert-batch":
            # insert-batch <table> <rows-json>
            toks = line.split(maxsplit=2)
            if len(toks) < 3:
                raise ValueError("insert-batch <table> <rows-json>")
            table = toks[1]
            rows = _parse_json(toks[2])
            if not isinstance(rows, list):
                rows = [rows]
            db.insert_batch(table, rows)
            print(f"ok ({len(rows)} row(s))")

        # ── Snapshots ──────────────────────────────────────────────────────
        elif cmd == "snapshot":
            snap_id = parts[1] if len(parts) > 1 else None
            snap = db.create_snapshot(snap_id)
            if snap is not None:
                sid = getattr(snap, 'snapshot_id', str(snap))
                print(f"snapshot: {sid}")
            else:
                print("ok")

        # ── WAL recovery ───────────────────────────────────────────────────
        elif cmd == "wal-recover":
            result = db.recover_from_wal()
            print(_dumps(result))

        # ── Compaction ─────────────────────────────────────────────────────
        elif cmd == "compact-start":
            db.start_compaction()
            print("ok")
        elif cmd == "compact-stop":
            db.stop_compaction()
            print("ok")
        elif cmd == "compact-table":
            table = parts[1] if len(parts) > 1 else None
            result = db.compact_table(table)
            print(_dumps(result))
        elif cmd == "compact-stats":
            print(_dumps(db.get_compaction_stats()))

        # ── Vacuum ─────────────────────────────────────────────────────────
        elif cmd == "vacuum":
            table = parts[1] if len(parts) > 1 else None
            try:
                result = db.vacuum(table)
                print(_dumps(result))
            except NotImplementedError as e:
                print(f"note: {e}")

        # ── Replication ────────────────────────────────────────────────────
        elif cmd == "replica-add":
            # replica-add <id> <endpoint>
            if len(parts) < 3:
                raise ValueError("replica-add <id> <endpoint>")
            db.add_replica(parts[1], parts[2])
            print("ok")
        elif cmd == "replica-remove" and len(parts) >= 2:
            ok = db.remove_replica(parts[1])
            print("ok" if ok else "not-found")
        elif cmd == "replica-stats":
            print(_dumps(db.get_replication_stats()))

        # ── Sharding ───────────────────────────────────────────────────────
        elif cmd == "shard-add":
            # shard-add <id> <endpoint> [range-start] [range-end]
            if len(parts) < 3:
                raise ValueError("shard-add <id> <endpoint> [range-start] [range-end]")
            sid_s, endpoint = parts[1], parts[2]
            rs = parts[3] if len(parts) > 3 else None
            re_ = parts[4] if len(parts) > 4 else None
            db.add_shard(sid_s, endpoint, rs, re_)
            print("ok")
        elif cmd == "shard-remove" and len(parts) >= 2:
            ok = db.remove_shard(parts[1])
            print("ok" if ok else "not-found")
        elif cmd == "shard-key":
            if len(parts) < 2:
                raise ValueError("shard-key <key>")
            raw = parts[1]
            try:
                key = _parse_json(raw)
            except ValueError:
                key = raw
            shard = db.get_shard_for_key(key)
            print(shard)
        elif cmd == "shard-stats":
            print(_dumps(db.get_sharding_stats()))

        # ── Media API ──────────────────────────────────────────────────────
        elif cmd == "media-upload":
            # media-upload <id> <content-type> <data>
            toks = line.split(maxsplit=3)
            if len(toks) < 4:
                raise ValueError("media-upload <id> <content-type> <data>")
            fid, content_type, data_str = toks[1], toks[2], toks[3]
            data_bytes = data_str.encode("utf-8")
            info = db.media_upload(fid, data_bytes, content_type,
                                   metadata={"source": "cli"})
            print(_dumps(info))
        elif cmd == "media-download" and len(parts) >= 2:
            result = db.media_download(parts[1])
            if result is None:
                print("not-found")
            else:
                data = result.get("data", b"")
                if isinstance(data, bytes):
                    data = data.decode("utf-8", errors="replace")
                print(data)
        elif cmd == "media-delete" and len(parts) >= 2:
            ok = db.media_delete(parts[1])
            print("ok" if ok else "not-found")
        elif cmd == "media-list":
            ct_filter = parts[1] if len(parts) > 1 else None
            files = db.media_list(ct_filter)
            for f in files:
                print(_dumps(f))
            print(f"({len(files)} file(s))")
        elif cmd == "media-stats":
            print(_dumps(db.media_stats()))

        # ── Streaming uploads ──────────────────────────────────────────────
        elif cmd == "stream-start":
            # stream-start <session-id> <total-size>
            if len(parts) < 3:
                raise ValueError("stream-start <session-id> <total-size>")
            db.stream_start_upload(parts[1], int(parts[2]),
                                   metadata={"source": "cli"})
            print("ok")
        elif cmd == "stream-chunk":
            # stream-chunk <session-id> <data>
            toks = line.split(maxsplit=2)
            if len(toks) < 3:
                raise ValueError("stream-chunk <session-id> <data>")
            chunk_bytes = toks[2].encode("utf-8")
            db.stream_upload_chunk(toks[1], chunk_bytes)
            print("ok")
        elif cmd == "stream-complete" and len(parts) >= 2:
            result = db.stream_complete_upload(parts[1])
            print(_dumps(result))
        elif cmd == "stream-status" and len(parts) >= 2:
            status = db.stream_get_status(parts[1])
            print(_dumps(status))
        elif cmd == "stream-cancel" and len(parts) >= 2:
            ok = db.stream_cancel(parts[1])
            print("ok" if ok else "not-found")
        elif cmd == "stream-sessions":
            status_filter = parts[1] if len(parts) > 1 else None
            sessions = db.stream_list_sessions(status_filter)
            for s in sessions:
                print(_dumps(s))
            print(f"({len(sessions)} session(s))")
        elif cmd == "stream-stats":
            print(_dumps(db.stream_stats()))

        # ── Time-series extras ─────────────────────────────────────────────
        elif cmd == "ts-batch":
            # ts-batch <metric> <points-json>  (array of [ts, val] or [ts, val, tags])
            toks = line.split(maxsplit=2)
            if len(toks) < 3:
                raise ValueError("ts-batch <metric> <points-json>")
            metric = toks[1]
            pts_raw = _parse_json(toks[2])
            pts = [(float(p[0]), float(p[1]), p[2] if len(p) > 2 else None)
                   for p in pts_raw]
            db.ts_write_batch(metric, pts)
            print(f"ok ({len(pts)} point(s))")
        elif cmd == "ts-downsample" and len(parts) >= 3:
            metric, resolution = parts[1], parts[2]
            agg = parts[3] if len(parts) > 3 else "avg"
            count = db.ts_downsample(metric, resolution, agg)
            print(count)
        elif cmd == "ts-retention":
            count = db.ts_apply_retention()
            print(f"removed {count} expired point(s)")

        # ── Column-store extras ────────────────────────────────────────────
        elif cmd == "cs-col-stats" and len(parts) >= 3:
            table, col = parts[1], parts[2]
            print(_dumps(db.cs_get_column_stats(table, col)))
        elif cmd == "cs-drop" and len(parts) >= 2:
            ok = db.cs_drop_table(parts[1])
            print("ok" if ok else "not-found")

        else:
            print("Unknown or invalid command. Type 'help'.")
    except Exception as exc:
        print(f"Error: {exc}")


def _sql_complete(text: str) -> bool:
    """True if ``text`` ends with a ``;`` outside quotes and comments."""
    i, n = 0, len(text)
    quote = None
    terminated = False
    while i < n:
        ch = text[i]
        if quote:
            if ch == quote:
                quote = None
            i += 1
            continue
        if ch in ("'", '"'):
            quote = ch
            terminated = False
        elif text.startswith("--", i):
            nl = text.find("\n", i)
            i = n if nl < 0 else nl
            continue
        elif text.startswith("/*", i):
            close = text.find("*/", i + 2)
            if close < 0:
                return False
            i = close + 2
            continue
        elif ch == ";":
            terminated = True
        elif not ch.isspace():
            terminated = False
        i += 1
    return terminated and quote is None


def _strip_sql_comments(text: str) -> str:
    """Remove ``--`` and ``/* */`` comments outside quotes (the SQL parser
    does not understand them)."""
    out, i, n, quote = [], 0, len(text), None
    while i < n:
        ch = text[i]
        if quote:
            out.append(ch)
            if ch == quote:
                quote = None
            i += 1
        elif ch in ("'", '"'):
            quote = ch
            out.append(ch)
            i += 1
        elif text.startswith("--", i):
            nl = text.find("\n", i)
            i = n if nl < 0 else nl
        elif text.startswith("/*", i):
            close = text.find("*/", i + 2)
            i = n if close < 0 else close + 2
            out.append(" ")
        else:
            out.append(ch)
            i += 1
    return "".join(out)


def _read_line(prompt):
    line = input(prompt)
    if line is None:  # AOT-compiled input() returns None on EOF
        raise EOFError
    return line


def run_shell(db, init_file=None):
    """Run interactive shell with the given DatabaseEngine instance.

    ``sql`` input is buffered across lines (continuation prompt ``...> ``)
    until a ``;`` outside quotes/comments.  Ctrl-C while a command runs
    prints ``interrupted`` and returns to the prompt; Ctrl-C at the prompt
    discards a partial statement, or leaves the shell when none is pending.
    An open transaction is rolled back (with a warning) on exit.

    Args:
        db: DatabaseEngine instance.
        init_file: Optional path to init file (default ``~/.dbrc``).
    """
    session = ShellSession()
    print("Universal DB shell. Type 'help' or 'exit'.")
    loaded = _load_init_file(db, init_file)
    if loaded:
        print(f"Loaded {loaded} command(s) from init file.")
    try:
        _shell_loop(db, session)
    finally:
        if session.txn is not None:
            tid, session.txn = session.txn, None
            print(f"warning: rolling back open transaction {tid}", file=sys.stderr)
            try:
                db.rollback_transaction(tid)
            except Exception as exc:
                print(f"warning: rollback failed: {exc}", file=sys.stderr)


def _shell_loop(db, session):
    buf = []
    while True:
        try:
            line = _read_line("...> " if buf else "db> ")
        except EOFError:
            print()
            if buf:
                _run_guarded(db, "\n".join(buf), session)
            return
        except KeyboardInterrupt:
            print()
            if buf:
                buf = []
                continue
            return
        if buf:
            buf.append(line)
            if _sql_complete("\n".join(buf)):
                _run_guarded(db, "\n".join(buf), session)
                buf = []
            continue
        line = line.strip()
        if not line:
            continue
        if line in ("exit", "quit"):
            return
        if line.split(maxsplit=1)[0] == "sql" and not _sql_complete(line):
            buf = [line]
            continue
        if line == "help":
            print("Commands:")
            print("  ── Table management ──────────────────────────────────────────")
            print("  create-table <name> <schema-json>")
            print("  drop-table <name>")
            print("  tables")
            print("  stats")
            print("  table-stats <name>")
            print("  ── CRUD ──────────────────────────────────────────────────────")
            print("  insert <table> <record-json>")
            print("  insert-batch <table> <rows-json>")
            print("  select <table> [query-json]")
            print("  update <table> <query-json> <updates-json>")
            print("  delete <table> <query-json>")
            print("  join <left> <right> <left-key> [right-key] [inner|left] [hash|merge]")
            print("  vacuum [table]")
            print("  ── SQL ───────────────────────────────────────────────────────")
            print("  sql <query>;                             (multi-line until ';'; BEGIN/COMMIT/ROLLBACK)")
            print("  ── Indexes ───────────────────────────────────────────────────")
            print("  create-index <table> <name> <cols-json> [hash|btree]")
            print("  find-by-index <table> <idx-name> <key>")
            print("  ── Transactions ──────────────────────────────────────────────")
            print("  tx-begin [read_committed|serializable|repeatable_read]")
            print("  tx-commit [txn-id]                       (default: current txn)")
            print("  tx-rollback [txn-id]")
            print("  ── Snapshots & WAL ───────────────────────────────────────────")
            print("  snapshot [id]")
            print("  wal-recover")
            print("  checkpoint")
            print("  ── Compaction ────────────────────────────────────────────────")
            print("  compact-start")
            print("  compact-stop")
            print("  compact-table [table]")
            print("  compact-stats")
            print("  ── Replication ───────────────────────────────────────────────")
            print("  replica-add <id> <endpoint>")
            print("  replica-remove <id>")
            print("  replica-stats")
            print("  ── Sharding ──────────────────────────────────────────────────")
            print("  shard-add <id> <endpoint> [range-start] [range-end]")
            print("  shard-remove <id>")
            print("  shard-key <key>")
            print("  shard-stats")
            print("  ── Key-Value ─────────────────────────────────────────────────")
            print("  kv-put <key> <value-json>")
            print("  kv-get <key>")
            print("  kv-delete <key>")
            print("  kv-keys [pattern]")
            print("  kv-exists <key>")
            print("  ── Vector index ──────────────────────────────────────────────")
            print("  vector-add <id> <vector-json> [meta-json]")
            print("  vector-search <vector-json> [k]")
            print("  vector-delete <id>")
            print("  vector-get <id>")
            print("  vector-stats")
            print("  ── Column-store ──────────────────────────────────────────────")
            print("  cs-create <name> <schema-json>")
            print("  cs-insert <table> <records-json>         (JSON array of rows)")
            print("  cs-scan <table> [columns-json]")
            print("  cs-agg <table> <col> <func> [group_by]   (sum|avg|min|max|count)")
            print("  cs-col-stats <table> <col>")
            print("  cs-tables")
            print("  cs-drop <table>")
            print("  cs-stats")
            print("  ── Time-series ───────────────────────────────────────────────")
            print("  ts-write <metric> <timestamp> <value> [tags-json]")
            print("  ts-batch <metric> <points-json>          (array of [ts,val] or [ts,val,tags])")
            print("  ts-read <metric> <start> <end>")
            print("  ts-latest <metric> [n]")
            print("  ts-agg <metric> <start> <end> [avg|sum|min|max|count]")
            print("  ts-downsample <metric> <resolution> [agg]")
            print("  ts-retention")
            print("  ts-metrics")
            print("  ts-stats")
            print("  ts-bench <count>")
            print("  ── Blob store ────────────────────────────────────────────────")
            print("  blob-put <id> <data>")
            print("  blob-get <id>")
            print("  blob-delete <id>")
            print("  blob-list [prefix]")
            print("  blob-stat <id>")
            print("  blob-stats")
            print("  ── Media API ─────────────────────────────────────────────────")
            print("  media-upload <id> <content-type> <data>")
            print("  media-download <id>")
            print("  media-delete <id>")
            print("  media-list [content-type]")
            print("  media-stats")
            print("  ── Streaming uploads ─────────────────────────────────────────")
            print("  stream-start <session-id> <total-size>")
            print("  stream-chunk <session-id> <data>")
            print("  stream-complete <session-id>")
            print("  stream-status <session-id>")
            print("  stream-cancel <session-id>")
            print("  stream-sessions [status]")
            print("  stream-stats")
            print("  ── Observability ─────────────────────────────────────────────")
            print("  metrics [name]")
            print("  cache-stats")
            print("  ─────────────────────────────────────────────────────────────")
            print("  exit")
            continue

        _run_guarded(db, line, session)


def _run_guarded(db, line, session):
    """Run one command; Ctrl-C aborts it without leaving the shell."""
    try:
        _execute_shell_command(db, line, session)
    except KeyboardInterrupt:
        print("interrupted")


if __name__ == "__main__":
    main()
