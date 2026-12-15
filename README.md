# Universal Database

A multi-model database with 5 storage engines (row, column, time-series, blob, vector), built in pure Python with zero external dependencies.

## Release 1.0.0

See [CHANGELOG.md](CHANGELOG.md) for highlights, upgrade notes and known limitations. Install with `pip install .` (Python 3.12+); console scripts `udb` (`main:main`) and `udb-cli` (`db_cli:main`).

## Documentation

Read the documentation at **[saraswatisystems.github.io/universal-database](https://saraswatisystems.github.io/universal-database/)**: step-by-step guides, a cheat sheet and practice labs with solutions.

The same pages are in this repository under [docs/wiki](docs/wiki/index.md).

## Quick Start

```python
from engine.database_engine import DatabaseEngine

db = DatabaseEngine(storage_type='memory')
db.create_table("users", {"id": int, "name": str, "email": str})
db.insert("users", {"id": 1, "name": "Alice", "email": "alice@example.com"})
print(db.select("users"))  # [{'id': 1, 'name': 'Alice', 'email': 'alice@example.com'}]
```

```bash
# Quick demo of all features
python3 example_app.py

# Interactive CLI shell
python3 db_cli.py shell
```

## Usage

### CRUD Operations

```python
from engine.database_engine import DatabaseEngine

db = DatabaseEngine(storage_type='memory')

# Create table
db.create_table("users", {"id": int, "name": str, "email": str, "age": int})

# Insert
db.insert("users", {"id": 1, "name": "Alice", "email": "alice@example.com", "age": 30})

# Select with filter
young_users = db.select("users", lambda r: r['age'] < 28)

# Update
db.update("users", {"id": 1}, {"age": 31})

# Delete
db.delete("users", lambda r: r['age'] < 26)
```

### Persistent Storage

```python
db = DatabaseEngine(storage_type='file', data_dir='./my_database')
db.create_table("products", {"id": int, "name": str, "price": float})
db.insert("products", {"id": 1, "name": "Laptop", "price": 999.99})
# Data survives restarts
```

### SQL Queries

```python
results = db.execute_sql("SELECT * FROM users WHERE age > 21")

# Aggregation
results = db.execute_sql("""
    SELECT department, COUNT(*) as count, AVG(salary) as avg_salary
    FROM employees
    GROUP BY department
    HAVING COUNT(*) > 5
""")

# JOIN
results = db.execute_sql("""
    SELECT u.name, o.total
    FROM users u
    INNER JOIN orders o ON u.id = o.user_id
    WHERE o.status = 'completed'
""")

# CTE
results = db.execute_sql("""
    WITH active_users AS (
        SELECT * FROM users WHERE status = 'active'
    )
    SELECT * FROM active_users WHERE created_at > '2024-01-01'
""")
```

### SQL DDL, Parameters and Transactions

```python
# DDL. Constraint clauses need enable_constraints=True,
# ALTER TABLE needs enable_schema_evolution=True.
db.execute_sql("CREATE TABLE t (id INT PRIMARY KEY, name TEXT UNIQUE, qty INT CHECK (qty >= 0) DEFAULT 0) USING row")
db.execute_sql("CREATE UNIQUE INDEX idx_name ON t (name)")
db.execute_sql("ALTER TABLE t ADD COLUMN note TEXT")   # also DROP/RENAME COLUMN
# ADD [CONSTRAINT n] UNIQUE (a, ...) -> constraint_add_unique;
# ADD [CONSTRAINT n] FOREIGN KEY (c) REFERENCES p (k) [ON DELETE CASCADE|RESTRICT|
# NO ACTION|SET NULL|SET DEFAULT] -> constraint_add_fk (single column; needs
# enable_constraints=True; existing rows are not checked).
db.execute_sql("ALTER TABLE t ADD CONSTRAINT uq_note UNIQUE (note)")
# TRUNCATE [TABLE] t runs DELETE FROM t: FK actions, triggers, feeds, CDC and undo
# apply, hidden == missing; allowed inside a txn (ROLLBACK restores the rows).
# A bound non-admin needs only DELETE rights (RLS limits it to visible rows), and
# the AUTOINCREMENT counter is NOT reset: the next id continues after the old max.
# (Deviation from Postgres: no separate TRUNCATE privilege, row triggers fire.)
db.execute_sql("TRUNCATE TABLE t")
db.execute_sql("DROP INDEX idx_name ON t")   # or "DROP INDEX [IF EXISTS] idx_name" (table resolved; ambiguous raises)
db.execute_sql("DROP TABLE IF EXISTS t")

# Parameters, transactions, RETURNING, EXPLAIN, introspection
db.execute_sql("SELECT * FROM users WHERE age > ?", [21])
db.execute_sql("INSERT INTO users (id, name) VALUES (1, 'a'), (2, 'b') RETURNING id", txn_id=tx)
db.execute_sql("EXPLAIN SELECT * FROM users")
db.execute_sql("SHOW TABLES")   # also DESCRIBE <t>, SHOW INDEXES FROM <t>
```

### Transactions

```python
from services.data_plane.core.transaction.interface import IsolationLevel

# Every isolation level runs as table-level strict two-phase locking (at least as
# strong as the requested level). enable_mvcc=True (default off) lets autocommit reads use snapshots.
txn = db.begin_transaction(isolation_level=IsolationLevel.SERIALIZABLE)
try:
    db.insert("orders", order_data, txn_id=txn)
    db.update("inventory", {"sku": sku}, {"quantity": new_qty}, txn_id=txn)
    db.commit_transaction(txn)
except Exception:
    db.rollback_transaction(txn)
    raise
```

### Column-Store Analytics

```python
db = DatabaseEngine(enable_column_store=True)
db.cs_create_table("sales", {"product": str, "revenue": float, "region": str})
# ... insert data ...
total = db.cs_aggregate("sales", "revenue", "sum")
by_region = db.cs_aggregate("sales", "revenue", "sum", group_by="region")
```

### Vector Similarity Search

```python
db = DatabaseEngine(enable_vector_index=True, vector_dimension=128)
db.vector_add("doc1", embedding, {"title": "Python Guide"})
results = db.vector_search(query_vector, k=10)
```

### Time-Series Metrics

```python
db = DatabaseEngine(enable_time_series=True)
db.ts_write_point("cpu.usage", time.time(), 45.2, {"host": "server1"})
avg = db.ts_aggregate("cpu.usage", start, end, aggregation='avg')
```

### Full-Text Search

```python
from services.data_plane.optional.fts import FTSIndex

index = FTSIndex()
index.add_document("doc1", "Python is a great programming language")
index.add_document("doc2", "Machine learning with Python and TensorFlow")

results = index.search("python programming")
results = index.search("python AND machine")
suggestions = index.suggest("pytho")   # prefix suggestions
```

### Constraints and Triggers

```python
# Note: with enable_constraints=True, constraints are enforced automatically on
# insert/update/delete; violations raise ConstraintViolationError
# (services.data_plane.core.constraints.interface).
# Triggers, stored procedures and UDFs are all enabled by enable_procedures=True.
db = DatabaseEngine(enable_constraints=True, enable_procedures=True)
db.constraint_add_check("orders", "total > 0", constraint_name="total_positive")
db.constraint_add_unique("orders", ["id"], constraint_name="id_unique")

# trigger_register(table, name, timing, event, body); the body is SQL / PL/SQL.
db.trigger_register(
    "orders", "audit_order_changes", "AFTER", "INSERT",
    "INSERT INTO order_audit (order_id, note) VALUES (NEW.id, 'created');"
)
# Triggers fire on insert, update and delete, including via SQL. A BEFORE trigger
# can rewrite NEW; RAISE EXCEPTION 'msg' raises TriggerAbortError with the message.
```

## Configuration

Enable only what you need:

```python
db = DatabaseEngine(
    storage_type='file',        # 'memory' or 'file'
    data_dir='./data',

    # Distributed features
    enable_cache=True,
    enable_observability=True,
    enable_replication=False,
    enable_sharding=False,

    # Specialized workloads
    enable_blob=True,
    enable_media_api=True,
    enable_streaming=True,
    enable_vector_index=True,
    vector_dimension=128,
    enable_time_series=True,
    enable_column_store=True,
)
```

### Durability (`storage_type='file'`)

```python
db = DatabaseEngine(storage_type='file', data_dir='./data',
                    wal_sync_mode='fsync')   # 'fsync' (default) | 'fdatasync' | 'none'
```
Env override: `DB_WAL_SYNC_MODE`. With `fsync`, every write is durable before the call returns:
WAL entry → data file → atomic metadata/catalog rewrite (tmp → fsync → rename) → directory fsync.
`insert_batch()` syncs each file once per batch, not once per row. `checkpoint()` fsyncs data before
truncating the WAL. `none` survives a process crash (OS page cache) but not
power loss. `file` and `lsm` storage are crash-durable (`memory` is not); `lsm` appends every put/delete to a CRC-framed `memtable.wal` (synced per `sync_mode`) and replays it on open; use of a closed LSM engine raises `RuntimeError`.
`btree` tables are also durable (see below).

### What survives reopen and crash (file storage)

- Row tables: WAL + data files (above).
- B+Tree tables: per-table WAL plus snapshot under `<data_dir>/_btree_tables/`.
- Blobs: content-addressed chunks plus manifests under `<data_dir>/_blobs/`. `blob_put(id, data)` accepts bytes, a file object or a path.
- Constraints: `<data_dir>/constraints.json`. Manage with `constraint_set_default(table, column, value)` and `constraint_remove(table, name)`.
- Triggers, UDFs and stored procedures: `<data_dir>/procedures.json`, reloaded on reopen. Python callables (UDFs, procedure/trigger functions) are NOT persisted; re-register them. `udf_drop(name)` removes a UDF; `drop_table` removes that table's triggers.
- Autoincrement (SQL `AUTOINCREMENT`/`AUTO_INCREMENT`/`SERIAL`/`GENERATED AS IDENTITY`): stored in catalog `column_options.json`; the counter continues across reopen. A durable high-water mark (`<data_dir>/auto_increment_hwm.json`) means ids may skip after a crash but are never reused. `lsm` storage keeps a persistent catalog in `<data_dir>/_catalog`. An unknown `storage_type` raises `ValueError`.
- Table, column, metric and stream names are encoded for the file system.
- The blob store is durable and thread-safe, but not safe for multiple processes sharing one data_dir.

### SQL and CLI

- `INSERT ... ON CONFLICT (cols) DO NOTHING` and `DO UPDATE SET col = excluded.col`.
- `''` escapes a quote inside SQL string literals. Table names must be identifiers.
- Trigger and procedure bodies can run SQL (including DDL in PL/SQL bodies); `NEW.col` and `:var` are bound as escaped literals. Trigger-body SQL joins the outer transaction.
- Statement atomicity: each insert/update/delete/SQL statement plus its trigger cascade rolls back as a unit.
- STATEMENT-level triggers fire once per statement and expose `ROW_COUNT`. `insert_batch` fires triggers, enforces constraints/DEFAULT/autoincrement and is all-or-nothing. `ON CONFLICT` fires INSERT (and UPDATE for DO UPDATE) statement triggers as Postgres does. Exceeding the recursion limit raises `TriggerRecursionError`.
- SQL expressions work in VALUES/SET, SELECT columns and WHERE: built-in functions and UDFs, `||`, CAST, column-to-column comparisons, JSON functions (`JSON_EXTRACT` etc.) and `->`/`->>`. `?` params are accepted everywhere.
- `ALTER TABLE ADD COLUMN ... DEFAULT` applies the default to new rows when constraints are enabled.
- PL/SQL `CURSOR` and `RECORD` are unsupported and raise `PLSQLSyntaxError` at create time.
- CSV/JSONL import/export: NULL is `\N` in CSV, imports are all-or-nothing unless streamed with `batch_size` (CLI `--batch-size N`), which commits every N rows.
- CLI: `python3 db_cli.py --data-dir ./data sql "SELECT ..."` (or env `DB_DATA_DIR`); also `import <table> <path>` and `export <table> <path>` (`--format csv|jsonl`, default from extension).

## What This Project Is

- A multi-model database that can be used in production systems, as of release 1.0.0
- One engine for SQL, document, time-series, vector, blob and full-text workloads
- Durable and transactional: write-ahead logging, crash recovery, ACID transactions, signed backups
- A modular, readable codebase that is also good for learning how databases work

## License

This project is **source-available**, not OSI "open source". The binding offer is in [NOTICE](NOTICE): the software is licensed under **either** of two licenses, at your option. If neither covers your use, you need a commercial license. This section is a plain-language summary only and grants no rights. If it conflicts with NOTICE or a license text, NOTICE and the license texts govern.

| License | File | Who it covers | Cost |
|---|---|---|---|
| PolyForm Noncommercial 1.0.0 | [LICENSE-NONCOMMERCIAL.md](LICENSE-NONCOMMERCIAL.md) | (a) any **noncommercial** purpose; (b) **personal** research, experiment, testing, study, hobby or private entertainment *with no anticipated commercial application*; (c) any **charitable organization, educational institution, public research organization, public safety or health organization, environmental protection organization, or government institution**, however it is funded | Free |
| PolyForm Small Business 1.0.0 | [LICENSE.md](LICENSE.md) | Use for the benefit of a company that has **fewer than 100** total employees **and** independent contractors, **and less than 1,000,000 USD** total revenue in the prior tax year. The 1,000,000 USD limit is in 2019 dollars and rises each year with US CPI-U inflation, so today it is higher than 1,000,000 USD. Commercial use is allowed | Free |
| Commercial license | Written agreement with Saraswati Systems LLP | Everyone else, for example a company at or above **either** limit using the software for its business | Paid |

How to decide:

1. Is your use noncommercial, or are you one of the organizations listed in (c)? Then use the Noncommercial license.
2. Otherwise, is your company below **both** limits (people and revenue)? Then use the Small Business license.
3. Otherwise, you may **evaluate** it free for 30 days (testing only, no production use; NOTICE section 5). After that you need a commercial license.

Points that are easy to get wrong:

- **"Your company" includes its group.** The Small Business limits count the organization you work for *plus* every organization that controls it, is controlled by it, or is under common control with it (LICENSE.md, *Definitions*). A small subsidiary of a large group does not qualify.
- **Revenue in rupees or other currencies** is converted to US dollars at the average Reserve Bank of India reference rate for that tax year (NOTICE section 6).
- **The 30-day evaluation is once per company**, counting its whole group, not once per version or per person. It covers testing only: no production use, no live business data in production, no service to others.
- **Both limits apply.** 99 people with 2 million USD revenue does not qualify, and neither do 150 people with no revenue.
- **Outgrowing the limits.** Once your company reaches either limit, the Small Business license no longer covers new use, so get a commercial license. Neither license has a grace period for growth. The 32-day period in both texts only applies to curing a violation after written notice.
- **Business use is not noncommercial.** A for-profit company using the software for its business, including internal tools, evaluation for business use, products or services, cannot rely on the Noncommercial license. Only the organizations listed in (c) are covered whatever their purpose.
- **Copies must keep the notice.** Anyone who receives a copy must also get the license terms (or a link to them) and the Required Notice line below.
- **Each recipient needs its own license.** Licenses cannot be sublicensed or transferred. If a small business gives you a copy, you still need your own qualifying license or a commercial license.
- **What governs.** Highest first: a signed commercial agreement (between its parties), then NOTICE, then the license texts, then everything else, including this README.

### Changes to licensing

- **Future versions may use different terms.** Saraswati Systems LLP may change the licenses, the eligibility limits, or the free and paid tiers for any future version, at its sole discretion and without notice. That includes moving future versions to a commercial-only license. Each version is licensed only under the license files included with that version.
- **Versions you already received keep their terms.** A copy you obtained under PolyForm Noncommercial or PolyForm Small Business stays under that license, on those terms, for as long as you comply with it. Using a newer version means accepting that version's license.
- **Commercial terms are set per agreement.** Price, scope, duration, territory, support and every other term of a commercial license are whatever the written agreement says. Saraswati Systems LLP may offer different terms to different licensees and may change its standard commercial terms at any time. A change does not affect an agreement already signed unless that agreement says otherwise.
- **No other rights.** Saraswati Systems LLP keeps all rights not expressly granted by an applicable license or a signed commercial agreement.

Required Notice: Copyright (c) 2026 Saraswati Systems LLP (LLPIN ACX-8687), Gopalganj, Bihar, India. Author: Abhinav Priyadarshi.

### Commercial licensing

A commercial license is a separate written agreement with Saraswati Systems LLP. You need one for any use not covered by either license above. To ask about one, or if you are unsure whether you qualify, email admin@saraswatisystems.com before you use the software.

### Contributing

Submitting a contribution in any way (pull request, patch, email, issue) means you agree that the [Contributor License Agreement](CLA.md) applies to it. You must also sign the CLA before your contribution can be accepted. Signing lets Saraswati Systems LLP distribute your work under any of its licenses, including commercial ones, while you keep your copyright. To sign, follow *How to sign* in CLA.md. Pull requests from people who have not signed it will be closed.
