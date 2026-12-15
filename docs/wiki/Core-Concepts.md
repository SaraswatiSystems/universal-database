# Core Concepts

[Home](index.md) · Previous: [Getting Started](Getting-Started.md) · Next: [Python API](Python-API.md)

## One facade, many services

Everything goes through one class, `DatabaseEngine` in [engine/database_engine.py](https://github.com/SaraswatiSystems/universal-database/blob/main/engine/database_engine.py). It owns a registry of services. Core services are always on. Optional services are created only when you pass their flag.

```text
              your code / CLI / HTTP gateway
                          |
                   DatabaseEngine          (engine/)
                          |
        +-----------------+------------------+
        |                                    |
   core services                      optional services
   (services/data_plane/core)         (services/data_plane/optional)
   storage, catalog, index,           SQL extras, FTS, vectors, views,
   execution, transactions,           security, backup, CDC, optimizer,
   constraints, procedures, blobs     replication, sharding, ...
```

## Tables and schemas

A table has a name and a schema. In Python, the schema maps column names to Python types (`int`, `str`, `float`, `bool`, `list`, `dict`). In SQL you write `INT`, `TEXT` and so on. Inserting a value of the wrong type raises `TypeError`.

## Storage type and table engine

These are two different choices.

**Storage type** is chosen once, for the whole database:

| `storage_type` | Where rows live | Survives restart |
|---|---|---|
| `'memory'` (default) | RAM | No |
| `'file'` | Data files plus a write-ahead log in `data_dir` | Yes |
| `'lsm'` | LSM tree in `data_dir` | Yes |
| `'btree'` | B+tree | See [Storage and Durability](Storage-and-Durability.md) |

**Table engine** is chosen per table:

```python
from engine.database_engine import DatabaseEngine

db = DatabaseEngine()
print(db.get_available_engines())   # ['row', 'column', 'lsm', 'btree', 'cow']

db.create_table("events", {"id": int, "kind": str}, engine='btree')
print(db.get_table_engine("events"))   # btree

db.execute_sql("CREATE TABLE facts (id INT, amount INT) USING column")
print(db.get_table_engine("facts"))    # column
```

Use `row` unless you have a reason. `column` suits analytics over few columns; `lsm` suits heavy writes; `btree` suits ordered reads.

## The five data models

| Model | What it stores | Enable with | Methods start with |
|---|---|---|---|
| Row | Tables of records | always on | `create_table`, `insert`, `select`, `execute_sql` |
| Column | Tables stored by column, for aggregates | `enable_column_store=True` | `cs_` |
| Time-series | Timestamped metric points | `enable_time_series=True` | `ts_` |
| Blob | Large binary objects, chunked and deduplicated | `enable_blob=True` | `blob_` |
| Vector | Embeddings for similarity search | `enable_vector_index=True` | `vector_` |

There is also a small key-value store (`kv_put`, `kv_get`) that is always on.

## Feature flags

Pass flags to the constructor. Enable only what you need.

| Flag | Gives you |
|---|---|
| `enable_constraints` | PRIMARY KEY, UNIQUE, CHECK, FOREIGN KEY, DEFAULT |
| `enable_schema_evolution` | `ALTER TABLE` |
| `enable_procedures` | Triggers, stored procedures, UDFs |
| `enable_views` | `CREATE VIEW` and materialized views through `view_create` |
| `enable_fts` | Full-text search through the engine |
| `enable_security` | Row-level security and column masking |
| `enable_admin` | Users, roles, grants, backups, monitoring |
| `enable_cdc` | Change data capture |
| `enable_optimizer` | `explain_query` with cost estimates, `ANALYZE` |
| `enable_mvcc` | Snapshot reads for autocommit queries |
| `enable_cache`, `enable_observability`, `enable_analytics` | Query cache, metrics and traces, query statistics |
| `enable_replication`, `enable_sharding`, `enable_ha`, `enable_mpp`, `enable_distributed` | Experimental, single-process distributed features |

> **Watch the spelling.** An unknown flag is accepted without an error and does nothing. There is no separate trigger flag: `enable_triggers=True` is ignored, and triggers come with `enable_procedures=True`.

## Source tree

| Path | Contents |
|---|---|
| [engine/](https://github.com/SaraswatiSystems/universal-database/tree/main/engine) | `DatabaseEngine`, the service registry, SQL DDL and transaction glue, the security gate |
| [services/data_plane/core/](https://github.com/SaraswatiSystems/universal-database/tree/main/services/data_plane/core) | Storage engines, catalog, indexes, execution, transactions, MVCC, constraints, procedures, blobs |
| [services/data_plane/optional/](https://github.com/SaraswatiSystems/universal-database/tree/main/services/data_plane/optional) | SQL extensions, FTS, vector, views, security, admin, backup and recovery, optimizer, replication, sharding |
| [services/control_plane/](https://github.com/SaraswatiSystems/universal-database/tree/main/services/control_plane) | Observability |
| [services/network/](https://github.com/SaraswatiSystems/universal-database/tree/main/services/network) | Wire protocol, TCP server, DB-API 2.0 client |
| [main.py](https://github.com/SaraswatiSystems/universal-database/blob/main/main.py) | The `udb` entry point: `cli`, `serve`, `demo`, `bench`, `init`, `status` |
| [db_cli.py](https://github.com/SaraswatiSystems/universal-database/blob/main/db_cli.py) | The `udb-cli` entry point and interactive shell |
| [http_gateway.py](https://github.com/SaraswatiSystems/universal-database/blob/main/http_gateway.py) | HTTP gateway and Web UI back end |
| [ui/](https://github.com/SaraswatiSystems/universal-database/tree/main/ui) | Web UI front end (plain HTML, CSS and JavaScript) |
| [tools/](https://github.com/SaraswatiSystems/universal-database/tree/main/tools) | `backup_cli.py`, `dbtool.py` |

## How a write travels (file storage)

1. Your call reaches `DatabaseEngine.insert`.
2. Constraints and BEFORE triggers run.
3. The table lock is taken (strict two-phase locking).
4. The change is appended to the write-ahead log and synced.
5. The data file is updated.
6. AFTER triggers, index updates and change feeds (FTS, CDC, views) run.
7. On error, the statement and everything its triggers did are rolled back together.

Next: [Python API](Python-API.md).
