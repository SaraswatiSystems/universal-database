#!/usr/bin/env python3
"""dbtool - JSON command line over engine/toolstore.py (see docs/TOOL_API.md).

    python3 tools/dbtool.py --db DIR <command> [args]

Every command prints one JSON object on stdout: ``{"ok": true, ...}`` and exit
0, or ``{"ok": false, "error": {"type", "message"}}`` and exit 1 (2 for usage
errors). Row/doc arguments are JSON; ``-`` reads JSON lines from stdin.
"""
import argparse
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

_OPS = (">=", "<=", "!=", ">", "<", "=")


class _UsageError(Exception):
    pass


class _Parser(argparse.ArgumentParser):
    def error(self, message):  # JSON instead of argparse's text + exit 2
        raise _UsageError(message)


def _json_arg(text):
    try:
        return json.loads(text)
    except ValueError as e:
        raise _UsageError(f"invalid JSON argument: {e}") from None


def _scalar(text):
    """CLI value: JSON if it parses (1, true, null, "x", [..]), else the raw string."""
    try:
        return json.loads(text)
    except ValueError:
        return text


def _where(args):
    where = {}
    for w in args.where or []:
        for op in _OPS:
            i = w.find(op)
            if i > 0:
                col, val = w[:i], _scalar(w[i + len(op):])
                cond = where.setdefault(col, {})
                if not isinstance(cond, dict):
                    raise _UsageError(f"column {col!r} given twice")
                cond["=" if op == "=" else op] = val
                break
        else:
            raise _UsageError(f"--where needs col=value / col>value ...: {w!r}")
    where = {c: (v["="] if list(v) == ["="] else v) for c, v in where.items()}
    if args.where_json:
        wj = _json_arg(args.where_json)
        if not isinstance(wj, dict):
            raise _UsageError("--where-json must be an object")
        where.update(wj)
    return where or None


def _number(text):
    """CLI number for ts bounds: a JSON int/float (usage error otherwise)."""
    try:
        v = json.loads(text)
    except ValueError:
        v = None
    if type(v) not in (int, float):
        raise argparse.ArgumentTypeError(f"not a number: {text!r}")
    return v


def _tag_args(items):
    tags = {}
    for t in items or []:
        k, eq, v = t.partition("=")
        if not eq or not k:
            raise _UsageError(f"--tag needs key=value: {t!r}")
        tags[k] = v
    return tags or None


def _add_where(s):
    s.add_argument("--where", action="append", help="col=v, col>v, col>=v, col<v, col<=v, col!=v")
    s.add_argument("--where-json", help='JSON where, e.g. {"kind": {"in": ["a", "b"]}}')


def _open(a):
    """open_store, retrying while another process holds the dir (--wait)."""
    from engine.toolstore import open_store
    return open_store(a.db, storage=a.storage, wait=a.wait or 0)


def _objects(arg):
    if arg == "-":
        out = []
        for line in sys.stdin:
            if line.strip():
                out.append(_json_arg(line))
        return out
    v = _json_arg(arg)
    return v if isinstance(v, list) else [v]


def build_parser():
    p = _Parser(prog="dbtool", description=__doc__,
                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--db", help="store directory (omit for an in-memory store)")
    p.add_argument("--storage", default="file", choices=["file", "lsm", "btree", "memory"])
    p.add_argument("--wait", type=float, default=0,
                   help="seconds to retry while another process holds the store dir")
    sub = p.add_subparsers(dest="cmd", required=True, parser_class=_Parser)

    sub.add_parser("version")
    sub.add_parser("tables")
    s = sub.add_parser("create-table")
    s.add_argument("table")
    s.add_argument("--schema", required=True, help='JSON {"col": "str|int|float|bool|dict|list|bytes"}')
    s.add_argument("--key")
    s = sub.add_parser("describe")
    s.add_argument("table")
    for name in ("insert", "upsert"):
        s = sub.add_parser(name)
        s.add_argument("table")
        s.add_argument("rows", help="JSON object or list, or - for JSON lines on stdin")
    for name in ("select", "count", "delete"):
        s = sub.add_parser(name)
        s.add_argument("table")
        _add_where(s)
        if name == "delete":
            s.add_argument("--all", action="store_true",
                           help="required to delete every row (no --where)")
        if name == "select":
            s.add_argument("--order-by")
            s.add_argument("--desc", action="store_true")
            s.add_argument("--limit", type=int)
            s.add_argument("--offset", type=int, default=0)
            s.add_argument("--columns", help="comma-separated")
    s = sub.add_parser("get")
    s.add_argument("table")
    s.add_argument("key", type=_scalar)
    s = sub.add_parser("update", help="set columns on matching rows (prints the rowcount)")
    s.add_argument("table")
    _add_where(s)
    s.add_argument("--all", action="store_true", help="required to update every row")
    s.add_argument("--set", required=True, help='JSON object {"col": value}')
    s = sub.add_parser("claim", help="atomic compare-and-set of an owner column")
    s.add_argument("table")
    s.add_argument("key", type=_scalar)
    s.add_argument("owner", nargs="?", type=_scalar)
    s.add_argument("--release", action="store_true", help="set the owner to null")
    s.add_argument("--expect", type=_scalar, default=None,
                   help="current owner required (default: null = unclaimed)")
    s.add_argument("--owner-col", default="owner")
    s = sub.add_parser("ts-write")
    s.add_argument("metric")
    s.add_argument("points", help='JSON point {"ts","value","tags"?} or list, or - for JSON lines')
    for name in ("ts-range", "ts-agg"):
        s = sub.add_parser(name)
        s.add_argument("metric")
        if name == "ts-agg":
            s.add_argument("fn", help="count, sum, avg, min, max")
        s.add_argument("start", type=_number)
        s.add_argument("end", type=_number)
        s.add_argument("--tag", action="append", help="key=value filter (repeatable)")
        if name == "ts-agg":
            s.add_argument("--group-by-tag")
    s = sub.add_parser("ts-metrics")
    s = sub.add_parser("cs-create")
    s.add_argument("table")
    s.add_argument("--schema", required=True, help='JSON {"col": "str|int|float|bool"}')
    s = sub.add_parser("cs-insert")
    s.add_argument("table")
    s.add_argument("rows", help="JSON object or list, or - for JSON lines on stdin")
    s = sub.add_parser("cs-scan")
    s.add_argument("table")
    _add_where(s)
    s.add_argument("--columns", help="comma-separated")
    s = sub.add_parser("cs-groupby")
    s.add_argument("table")
    s.add_argument("--by", required=True, help="comma-separated group-by columns")
    s.add_argument("--agg", required=True, help='JSON {"out": ["fn", "col" | "*"]}')
    _add_where(s)
    s = sub.add_parser("cs-tables")
    s = sub.add_parser("kv-get")
    s.add_argument("key")
    s = sub.add_parser("kv-put")
    s.add_argument("key")
    s.add_argument("value", help="JSON value")
    s.add_argument("--ttl", type=float)
    s = sub.add_parser("kv-put-many")
    s.add_argument("items", help='JSON object {key: value} or - for {"key","value"} lines')
    s = sub.add_parser("kv-delete")
    s.add_argument("key")
    s = sub.add_parser("kv-scan")
    s.add_argument("prefix", nargs="?", default="")
    s.add_argument("--limit", type=int)
    s = sub.add_parser("fts-index", help="create an index (optionally from a table)")
    s.add_argument("name")
    s.add_argument("--table")
    s.add_argument("--columns", help="comma-separated text columns (with --table)")
    s.add_argument("--key", help="row id column (default: the table key)")
    s.add_argument("--follow", action="store_true",
                   help="the index follows the table's later writes (default: one-off snapshot)")
    s.add_argument("--no-follow", action="store_true",
                   help="accepted no-op: a snapshot is the default")
    s = sub.add_parser("fts-add")
    s.add_argument("name")
    s.add_argument("doc_id", help="document id, or - for JSON lines {id, text, metadata?} on stdin")
    s.add_argument("text", nargs="?")
    s.add_argument("--metadata", help="JSON object")
    s = sub.add_parser("fts-remove")
    s.add_argument("name")
    s.add_argument("doc_id")
    s = sub.add_parser("fts-search")
    s.add_argument("name")
    s.add_argument("query")
    s.add_argument("-k", type=int, default=10)
    s.add_argument("--syntax", default="keywords", choices=["keywords", "query"])
    s = sub.add_parser("fts-save", help="export an index to a file")
    s.add_argument("name")
    s.add_argument("path")
    s = sub.add_parser("fts-load", help="import an exported index file as NAME")
    s.add_argument("name")
    s.add_argument("path")
    s.add_argument("--replace", action="store_true")
    s = sub.add_parser("fts-list")
    s = sub.add_parser("fts-drop")
    s.add_argument("name")
    return p


def run(a):
    from engine.toolstore import API_VERSION
    if a.cmd == "version":
        return {"api_version": API_VERSION}
    with _open(a) as st:
        c = a.cmd
        if c == "tables":
            return {"tables": st.tables()}
        if c == "create-table":
            sch = _json_arg(a.schema)
            return {"created": st.create_table(a.table, sch, key=a.key)}
        if c == "describe":
            return st.describe(a.table)
        if c == "insert":
            return {"inserted": st.insert_many(a.table, _objects(a.rows))}
        if c == "upsert":
            res = [st.upsert(a.table, r) for r in _objects(a.rows)]
            return {"result": res[0]} if len(res) == 1 else {"results": res}
        if c == "select":
            cols = a.columns.split(",") if a.columns else None
            rows = st.select(a.table, _where(a), order_by=a.order_by, desc=a.desc,
                             limit=a.limit, offset=a.offset, columns=cols)
            return {"rows": rows, "count": len(rows)}
        if c == "count":
            return {"count": st.count(a.table, _where(a))}
        if c == "delete":
            return {"deleted": st.delete(a.table, _where(a), all=a.all)}
        if c == "get":
            row = st.get(a.table, a.key)
            return {"found": row is not None, "row": row}
        if c == "update":
            ch = _json_arg(a.set)
            return {"updated": st.update(a.table, _where(a), ch, all=a.all)}
        if c == "claim":
            if a.release == (a.owner is not None):
                raise _UsageError("claim needs OWNER or --release (not both)")
            return {"claimed": st.claim(a.table, a.key, None if a.release else a.owner,
                                        owner_col=a.owner_col, expect=a.expect)}
        if c == "ts-write":
            return {"written": st.ts_write(a.metric, _objects(a.points))}
        if c == "ts-range":
            return {"points": st.ts_range(a.metric, a.start, a.end, tags=_tag_args(a.tag))}
        if c == "ts-agg":
            r = st.ts_agg(a.metric, a.fn, a.start, a.end, tags=_tag_args(a.tag),
                          group_by_tag=a.group_by_tag)
            return {"groups": r} if a.group_by_tag is not None else {"value": r}
        if c == "ts-metrics":
            return {"metrics": st.ts_metrics()}
        if c == "cs-create":
            return {"created": st.cs_create(a.table, _json_arg(a.schema))}
        if c == "cs-insert":
            return {"inserted": st.cs_insert(a.table, _objects(a.rows))}
        if c == "cs-scan":
            cols = a.columns.split(",") if a.columns else None
            rows = st.cs_scan(a.table, _where(a), columns=cols)
            return {"rows": rows, "count": len(rows)}
        if c == "cs-groupby":
            rows = st.cs_groupby(a.table, a.by.split(","), _json_arg(a.agg), where=_where(a))
            return {"rows": rows, "count": len(rows)}
        if c == "cs-tables":
            return {"tables": st.cs_tables()}
        if c == "kv-get":
            miss = object()
            v = st.kv_get(a.key, default=miss)
            return {"found": v is not miss, "value": None if v is miss else v}
        if c == "kv-put":
            st.kv_put(a.key, _json_arg(a.value), ttl=a.ttl)
            return {}
        if c == "kv-put-many":
            if a.items == "-":
                items = {o["key"]: o.get("value") for o in _objects("-")}
            else:
                items = _json_arg(a.items)
            return {"put": st.kv_put_many(items)}
        if c == "kv-delete":
            return {"deleted": st.kv_delete(a.key)}
        if c == "kv-scan":
            return {"items": [{"key": k, "value": v} for k, v in st.kv_scan(a.prefix, a.limit)]}
        if c == "fts-index":
            existed = a.name in st.fts_names()
            ix = st.fts(a.name)
            out = {"created": not existed}
            if a.table:
                if not a.columns:
                    raise _UsageError("--table needs --columns")
                out["indexed"] = ix.index_table(a.table, a.columns.split(","), key=a.key,
                                               follow=a.follow)
            ix.save()
            out["count"] = ix.count()
            return out
        if c == "fts-add":
            ix = st.fts(a.name, create=False)
            if a.doc_id == "-":
                ix.add_many(_objects("-"))
            else:
                if a.text is None:
                    raise _UsageError("fts-add needs TEXT (or - for stdin)")
                ix.add(a.doc_id, a.text, metadata=_json_arg(a.metadata) if a.metadata else None)
            ix.save()
            return {"count": ix.count()}
        if c == "fts-remove":
            ix = st.fts(a.name, create=False)
            r = ix.remove(a.doc_id)
            ix.save()
            return {"removed": r, "count": ix.count()}
        if c == "fts-search":
            hits = st.fts(a.name, create=False).search(a.query, k=a.k, syntax=a.syntax)
            return {"hits": hits}
        if c == "fts-save":
            return {"saved": st.fts(a.name, create=False).save(os.path.abspath(a.path)),
                    "path": os.path.abspath(a.path)}
        if c == "fts-load":
            ix = st.fts_import(a.name, a.path, replace=a.replace)
            return {"count": ix.count()}
        if c == "fts-list":
            return {"indexes": st.fts_names()}
        if c == "fts-drop":
            return {"dropped": st.fts_drop(a.name)}
    raise _UsageError(f"unknown command {a.cmd!r}")


def main(argv=None):
    try:
        a = build_parser().parse_args(argv)
        out = run(a)
        print(json.dumps({"ok": True, **out}, default=str, sort_keys=True))
        return 0
    except _UsageError as e:
        print(json.dumps({"ok": False, "error": {"type": "UsageError", "message": str(e)}}))
        return 2
    except SystemExit as e:  # --help
        return int(e.code or 0)
    except Exception as e:  # noqa: BLE001
        print(json.dumps({"ok": False, "error": {"type": type(e).__name__, "message": str(e)}}))
        return 1


if __name__ == "__main__":
    sys.exit(main())
