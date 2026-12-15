# Storage and Durability

[Home](index.md) · Previous: [Transactions](Transactions.md) · Next: [Specialised Engines](Specialised-Engines.md)

## Choose a storage type

| `storage_type` | Use it when | Crash-durable |
|---|---|---|
| `'memory'` | Tests, experiments, learning | No |
| `'file'` | You want data to survive restarts | Yes |
| `'lsm'` | You write far more than you read | Yes |

## File storage

```python
from engine.database_engine import DatabaseEngine

with DatabaseEngine(storage_type='file', data_dir='./wiki_demo_db') as db:
    if "products" not in db.list_tables():
        db.create_table("products", {"id": int, "name": str, "price": float})
    db.insert("products", {"id": 1, "name": "Laptop", "price": 999.99})

# Reopen: the data is still there
with DatabaseEngine(storage_type='file', data_dir='./wiki_demo_db') as db:
    print(len(db.select("products")) >= 1)   # True
```

## One writer per data directory

A data directory can be open in only one engine at a time.

```python
from engine.dir_lock import DataDirLockedError

first = DatabaseEngine(storage_type='file', data_dir='./wiki_demo_db')
try:
    DatabaseEngine(storage_type='file', data_dir='./wiki_demo_db')
except DataDirLockedError as exc:
    print("locked:", exc)
first.close()
```

Always call `close()` or use `with`. The lock is the `.lock` file in the data directory.

## How durable is a write?

`wal_sync_mode` sets the trade-off between safety and speed.

| `wal_sync_mode` | A process crash | A power loss | Speed |
|---|---|---|---|
| `'fsync'` (default) | Safe | Safe | Slowest |
| `'fdatasync'` | Safe | Safe | Faster |
| `'none'` | Safe | Recent writes can be lost | Fastest |

```python
db = DatabaseEngine(storage_type='file', data_dir='./wiki_demo_db', wal_sync_mode='fsync')
db.checkpoint()   # sync data files, then truncate the write-ahead log
db.close()
```

You can also set the environment variable `DB_WAL_SYNC_MODE`.

With `fsync`, a write is on disk before the call returns: the WAL entry first, then the data file, then an atomic rewrite of metadata. `insert_batch` syncs once per batch, so it is much faster than many single inserts.

## What is inside a data directory

| Path | Contents |
|---|---|
| `<table>.dat`, `<table>.meta` | Row data and metadata of a table |
| `wal/` | Write-ahead log |
| `catalog.json` | Table list and schemas |
| `constraints.json` | Constraints |
| `procedures.json` | Triggers, UDFs and stored procedures (SQL bodies only) |
| `_blobs/` | Blob chunks and manifests |
| `_column_store/` | Column-store tables |
| `_backups/` | Backups made with `backup_create` |
| `audit.log*` | Audit log and its key |
| `.lock` | Single-writer lock |

Do not edit these files by hand.

## What is not saved

- Python functions you registered (UDFs, trigger or procedure callables). Register them again after reopen. Bodies written in SQL or PL/SQL are saved.
- Row-level security rules given as a Python `filter_fn`. Declarative rules are saved.
- Anything in a `memory` database.

## Crash safety

- CREATE TABLE and DROP TABLE are crash-safe. A DDL statement cut short by a crash is completed on the next open.
- An uncommitted transaction is rolled back on the next open.
- Autoincrement ids may skip after a crash but are never reused.

## Table engines on file storage

Per-table engines (`engine='column'`, `'lsm'`, `'btree'`) keep their own files under the data directory. One known limit in 1.0.0: `storage_type='btree'` for the whole database is memory-only.

Next: [Specialised Engines](Specialised-Engines.md).
