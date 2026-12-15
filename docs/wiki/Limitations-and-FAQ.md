# Limitations and FAQ

[Home](index.md)

## What this project is for

- Production systems that need a single-node, multi-model database, as of release 1.0.0.
- SQL, document, time-series, vector, blob and full-text workloads in one engine.
- Learning how databases work, by reading and changing a complete one.

Release 1.0.0 is built for single-node deployments. Check the limits below against your needs before you deploy.

## Known limitations in 1.0.0

| Area | Limitation |
|---|---|
| Concurrency | One writer process per data directory. Locks are per table, not per row. |
| Network | The HTTP gateway, CLI and replication send plaintext. |
| High availability | Membership and health data only. No automatic failover. |
| Replication, sharding, MPP, CDC | Single-process or experimental. LSM CDC events are in memory and can be lost on a crash. |
| B+tree | `storage_type='btree'` through `DatabaseEngine` is memory-only. |
| JSON queries | Writes through `execute_json` skip the transaction journal, feeds and CDC. |
| Statistics | `get_table_stats` raises `NotImplementedError` on btree and lsm tables. |
| PL/SQL | No `CASE`, `--` comments, quoted identifiers, `CURSOR` or `RECORD`. |
| Security | A unique-constraint error on a masked column can reveal that a hidden value exists. Query time on RLS tables can hint at the number of hidden rows. |
| Read-only mode | A read-only open still writes some metadata files. |

The authoritative list is in the [CHANGELOG](https://github.com/SaraswatiSystems/universal-database/blob/main/CHANGELOG.md).

## Frequently asked questions

**I get `DataDirLockedError`.**
Another engine has the data directory open. Close it with `db.close()`, or use `with DatabaseEngine(...) as db:`. If a program crashed, check that no process is still running before you retry.

**My data is gone after a restart.**
The default storage is memory. Pass `storage_type='file', data_dir='...'`, or `--data-dir` on the command line.

**My trigger never fires.**
Triggers are turned on by `enable_procedures=True`. A flag such as `enable_triggers` is ignored without an error. Register triggers with `db.trigger_register(...)`.

**`update()` says it got an unexpected keyword argument `transaction`.**
The keyword is `txn_id`: `db.update(table, query, changes, txn_id=txn)`.

**My CHECK or UNIQUE rule is not enforced.**
Create the engine with `enable_constraints=True`.

**`ALTER TABLE` fails.**
Create the engine with `enable_schema_evolution=True`. Remember that DDL is refused inside an explicit transaction.

**A feature method raises `RuntimeError: ... not enabled`.**
The message names the flag to pass, for example `enable_fts=True` or `enable_admin=True`. See the flag table in [Core Concepts](Core-Concepts.md#feature-flags).

**`TypeError: Field 'x' expects str, got list`.**
The value does not match the column type in the schema. Fix the value, or declare the column with the right type (`list`, `dict`, ...).

**My join result has keys like `'u.name'`.**
A column chosen through a table alias keeps the alias. Write `u.name AS name`.

**The server refuses to start on `0.0.0.0`.**
Set `DB_GATEWAY_TOKEN` to a token of at least 32 characters first.

**Can two programs share one database?**
Not by opening the same data directory. Run one server (`python3 main.py serve`) and let the programs talk to it over HTTP.

**Can I use this at work?**
Read the licence section of the [README](https://github.com/SaraswatiSystems/universal-database/blob/main/README.md#license). Noncommercial use and small businesses are covered for free; larger companies need a commercial licence.

## Getting help and contributing

- Start with the docstrings in [engine/database_engine.py](https://github.com/SaraswatiSystems/universal-database/blob/main/engine/database_engine.py); they describe arguments, return values and errors for each method.
- Contributions need a signed [Contributor License Agreement](https://github.com/SaraswatiSystems/universal-database/blob/main/CLA.md).
