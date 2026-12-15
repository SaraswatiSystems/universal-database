# CLI and Shell

[Home](index.md) · Previous: [Security](Security.md) · Next: [HTTP Gateway and Web UI](HTTP-Gateway-and-Web-UI.md)

There are two command-line programs.

| Program | Installed as | Purpose |
|---|---|---|
| `python3 db_cli.py` | `udb-cli` | One-shot commands, import and export, the interactive shell |
| `python3 main.py` | `udb` | Start the shell or the HTTP server, run the demo and benchmarks |

## One-shot commands

Give `--data-dir` so that the data is kept. Without it the database is in memory and each command starts empty.

```bash
python3 db_cli.py --data-dir ./data create-table users '{"id": "int", "name": "str"}'
python3 db_cli.py --data-dir ./data insert users '{"id": 1, "name": "Alice"}'
python3 db_cli.py --data-dir ./data select users '{"id": 1}'
python3 db_cli.py --data-dir ./data sql "SELECT * FROM users"
python3 db_cli.py --data-dir ./data update users '{"id": 1}' '{"name": "Alicia"}'
python3 db_cli.py --data-dir ./data delete users '{"id": 1}'
```

Schemas and rows are JSON. Type names in a schema are strings: `"int"`, `"str"`, `"float"`, `"bool"`.

You can set the environment variable `DB_DATA_DIR` in place of `--data-dir`. `--storage` picks `memory`, `file`, `lsm` or `btree`; the default is `file` when a data directory is given.

## Import and export

```bash
python3 db_cli.py --data-dir ./data export users users.csv
python3 db_cli.py --data-dir ./data import users users.csv
python3 db_cli.py --data-dir ./data import users big.jsonl --batch-size 1000
```

- The format comes from the file extension (`.csv`, `.jsonl`, `.ndjson`), or from `--format csv|jsonl`.
- The table must exist before an import.
- An import is all-or-nothing. With `--batch-size N` it commits every N rows instead, which suits large files.
- In CSV, NULL is written as `\N`.

## Interactive shell

```bash
python3 db_cli.py --data-dir ./data shell
```

```text
Universal DB shell. Type 'help' or 'exit'.
db> tables
db> insert users {"id": 2, "name": "Bob"}
db> sql SELECT COUNT(*) AS n
...>   FROM users;
db> tx-begin
db> insert users {"id": 3, "name": "Cy"}
db> tx-rollback
db> exit
```

- A `sql` command continues over several lines until a `;`.
- Ctrl-C cancels the current command. At an empty prompt it leaves the shell.
- An open transaction is rolled back when you exit.
- Commands in `~/.dbrc` run when the shell starts.

### Shell commands by group

| Group | Commands |
|---|---|
| Tables | `create-table`, `drop-table`, `tables`, `stats`, `table-stats` |
| Rows | `insert`, `insert-batch`, `select`, `update`, `delete`, `join`, `vacuum` |
| SQL | `sql <query>;` |
| Indexes | `create-index`, `find-by-index` |
| Transactions | `tx-begin`, `tx-commit`, `tx-rollback` |
| WAL | `snapshot`, `wal-recover`, `checkpoint` |
| Key-value | `kv-put`, `kv-get`, `kv-delete`, `kv-keys`, `kv-exists` |
| Vectors | `vector-add`, `vector-search`, `vector-delete`, `vector-get`, `vector-stats` |
| Column store | `cs-create`, `cs-insert`, `cs-scan`, `cs-agg`, `cs-col-stats`, `cs-tables`, `cs-drop` |
| Time-series | `ts-write`, `ts-batch`, `ts-read`, `ts-latest`, `ts-agg`, `ts-downsample`, `ts-metrics` |
| Blobs and media | `blob-put`, `blob-get`, `blob-list`, `blob-stat`, `media-upload`, `media-download` |
| Other | `compact-*`, `replica-*`, `shard-*`, `stream-*`, `metrics`, `cache-stats` |

Type `help` in the shell for the full list with arguments.

## `main.py` commands

```bash
python3 main.py version                                   # version and features
python3 main.py cli                                       # interactive shell (default)
python3 main.py --storage-type file --data-dir ./data cli # shell on file storage
python3 main.py init --data-dir ./data                    # create a data directory with a config file
python3 main.py demo                                      # run example_app.py
python3 main.py bench                                     # run benchmarks
python3 main.py serve                                     # HTTP gateway on 127.0.0.1:8080
python3 main.py status                                    # is a server running?
```

Global flags go before the command. The most useful ones:

| Flag | Meaning |
|---|---|
| `--storage-type TYPE` | Storage type: `memory` (default), `file`, `lsm` or `btree` |
| `--data-dir DIR` | Data directory (default `./data`) |
| `--read-only` | Refuse all writes |
| `--log-level LEVEL` | Log detail: `DEBUG`, `INFO`, `WARNING` or `ERROR` |
| `--enable-column-store`, `--enable-time-series`, `--enable-vector-index`, `--enable-mvcc` | Turn on one feature |
| `--enable-all` | Turn on every feature flag |
| `--config FILE` | Read settings from a JSON file |

Settings are read in this order, later wins: defaults, config file, environment variables (`DATABASE_STORAGE_TYPE`, `DATABASE_DATA_DIR`, ...), command-line flags.

## Other tools

- `python3 tools/backup_cli.py --data-dir DIR --storage-type file list|verify|restore`: work with backups from the command line.
- `python3 tools/dbtool.py --db DIR <command>`: a JSON-in, JSON-out tool for scripts. Every command prints one JSON object.

Next: [HTTP Gateway and Web UI](HTTP-Gateway-and-Web-UI.md).
