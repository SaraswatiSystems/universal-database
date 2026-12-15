# Universal Database Wiki

Universal Database is a multi-model database written in pure Python 3.12+ with no required dependencies. One class, `DatabaseEngine`, gives you row tables, SQL, transactions, column-store analytics, time-series, vectors, blobs and full-text search.

This wiki teaches it in three ways: **read** the guides, **copy** the examples (every Python example here was run against release 1.0.0), and **practise** with the labs.

> Release 1.0.0 can be used in production systems as a single-node database. Read [Limitations and FAQ](Limitations-and-FAQ.md) before you deploy.

## Start here

| If you want to... | Go to |
|---|---|
| Install it and run your first query in 5 minutes | [Getting Started](Getting-Started.md) |
| Understand how the pieces fit together | [Core Concepts](Core-Concepts.md) |
| Practise with exercises and solutions | [Practice Labs](Practice-Labs.md) |
| Look something up quickly | [Cheat Sheet](Cheat-Sheet.md) |

## Guides

1. [Getting Started](Getting-Started.md): install, first table, first query, the three ways to use the database.
2. [Core Concepts](Core-Concepts.md): engines, feature flags, the source tree.
3. [Python API: Tables and CRUD](Python-API.md): create, insert, select, update, delete, indexes, joins, key-value.
4. [SQL Guide](SQL-Guide.md): DDL, queries, joins, CTEs, window functions, upsert, views.
5. [Transactions](Transactions.md): begin, commit, rollback, savepoints, isolation.
6. [Storage and Durability](Storage-and-Durability.md): memory, file, LSM, B+tree, what survives a crash.
7. [Specialised Engines](Specialised-Engines.md): vectors in depth, time-series, column store, blobs, media.
8. [Search and Indexes](Search-and-Indexes.md): hash and B-tree indexes, full-text search, GIN, BRIN, GiST.
9. [Constraints, Triggers and Procedures](Constraints-Triggers-Procedures.md): data rules, triggers, stored procedures, UDFs.
10. [Security](Security.md): users, grants, row-level security, column masking, audit log.
11. [CLI and Shell](CLI-and-Shell.md): `db_cli.py`, the interactive shell, CSV and JSONL import and export.
12. [HTTP Gateway and Web UI](HTTP-Gateway-and-Web-UI.md): `main.py serve`, the REST endpoints, the browser UI.
13. [Operations](Operations.md): backups, change data capture, maintenance, monitoring.
14. [More Features](More-Features.md): JSON queries, materialized views, cache, row expiry, streams, metrics.

## Practise

- [Practice Labs](Practice-Labs.md): ten labs from beginner to advanced, each with hidden solutions.
- [Cheat Sheet](Cheat-Sheet.md): one page of the most used calls.

## Suggested learning path

| Level | Read | Then do |
|---|---|---|
| Beginner | Getting Started, Python API, SQL Guide | Labs 1 to 3 |
| Intermediate | Transactions, Storage and Durability, Constraints, Triggers and Procedures | Labs 4 to 6 |
| Advanced | Specialised Engines, Search and Indexes, Security, Operations, More Features | Labs 7 to 10 |

## Licence

The software is source-available under PolyForm Noncommercial 1.0.0 or PolyForm Small Business 1.0.0, at your choice. Larger companies need a commercial licence. The binding terms are in [NOTICE](https://github.com/SaraswatiSystems/universal-database/blob/main/NOTICE); the [README](https://github.com/SaraswatiSystems/universal-database/blob/main/README.md#license) has a plain summary.
