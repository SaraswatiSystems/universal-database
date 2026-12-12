# Changelog

## 1.0.0

First release. Pure Python 3.12+, no required dependencies (`msgpack` optional). Dual-licensed, source-available: PolyForm Small Business 1.0.0 (LICENSE.md) or PolyForm Noncommercial 1.0.0 (LICENSE-NONCOMMERCIAL.md), at the user's choice, under the binding offer in NOTICE; contributions require the CLA (CLA.md). Larger companies need a commercial license after an optional 30-day evaluation.

### Highlights
- Five storage engines (row, column, time-series, blob, vector) behind one `DatabaseEngine` class. File-backed modes: `file`, `lsm`, B+tree and column tables.
- ACID transactions with table-level strict two-phase locking and a durable undo journal, so uncommitted writes roll back after a crash. Optional MVCC snapshot reads (`enable_mvcc=True`).
- SQL: DDL, parameters, transactions (BEGIN / SAVEPOINT), JOIN ON / USING, CTEs (including recursive ones), window functions, RETURNING, EXPLAIN / ANALYZE, views, VACUUM.
- Constraints, triggers, stored procedures (PL/SQL subset) and UDFs.
- Full-text search, GiST / GIN / BRIN indexes, vector search (HNSW, IVF, PQ / SQ).
- Security:
  - authentication: SCRAM-SHA-256 and PBKDF2;
  - access control: ACLs, row-level security and column masking (hidden columns behave as if missing);
  - auditing: an HMAC-chained audit log;
  - backups: HMAC-signed.
- Client/server protocol, connection pooling, an HTTP gateway and a Web UI (bearer token of at least 32 characters, Host allowlist, strict CSP).
- Replication, sharding, MPP query and CDC. These are single-process or experimental.

### Behaviour to know
- A `data_dir` has a single writer. A second engine raises `DataDirLockedError`; use `with DatabaseEngine(...) as db:` or call `close()`.
- `select()` and SQL SELECT return copies.
- SQL DDL inside an explicit transaction raises.
- CREATE/DROP TABLE are crash-safe: a DDL interrupted by a crash is completed on the next open, and new DDL raises `DDLIntentPendingError` until then.
- Malformed full-text-search queries raise `ValueError` (HTTP 400).
- With a principal bound, a plain user's UPDATE/DELETE matches only rows SELECT would show. SQL or PL/SQL that reads a column masked for that principal in a WHERE, SET, ON CONFLICT, INSERT ... VALUES subquery or `SELECT INTO` raises `PermissionError`.
- SQL `DROP INDEX` without `ON` finds the index among visible tables; `IF EXISTS` is allowed; more than one match raises `ValueError`.
- Web UI query-builder errors are fixed text and never echo your input.

### Upgrading from pre-1.0 data dirs
Opening an older data dir needs no manual step:
- Table, column, metric and stream directories written under older naming are still found; no data is moved. Orphaned directories are moved to `~col_orphans/` and `~lsm_orphans/`.
- Saved full-text indexes from an older analyzer version are re-indexed on load and rewritten once. Older blob manifest file names are migrated.
- Older backup files still load. Backups with only a plain sha256 checksum are refused unless `allow_legacy_checksum=True`; restore refuses a backup without a checksum.
- Each data dir now holds a `.lock` file for the single-writer lock.

Limits when opening data dirs written by pre-1.0 builds:
- **lsm secondary indexes are not carried over.** An old lsm dir opens with its rows intact but no secondary indexes; `find_by_index` raises `IndexNotFoundError` until you recreate them with `create_index`. A warning is logged on open.
- **Old WAL lines in file dirs are skipped, not replayed**, because replaying them would duplicate rows. They are kept in `wal/legacy_wal.log`. If the old build crashed in the middle of a write, that one unacknowledged write can be lost; to be safe, run `recover_from_wal` with the old build before opening the dir with this release.

### Known limitations
- Values in masked UNIQUE columns: a constraint error can reveal that a hidden value exists.
- lsm change data capture (CDC) is in memory only; events can be lost on a crash.
- B+tree storage through `DatabaseEngine` is memory-only.
- High availability through `DatabaseEngine` is membership and health metadata only. There is no automatic failover, Raft or promotion.
- The HTTP gateway, CLI and replication shipping send plaintext. Use them only on trusted networks.
- JSON-query writes do not go through the transaction journal, feeds or CDC.
- A read-only open still writes some metadata files (lsm `catalog.json`; on file storage `wal/lsn_hwm`, `<table>.meta` and `wal.log`).
- `get_table_stats` on btree and lsm tables raises `NotImplementedError`; memory and file storage return stats.
- PL/SQL has no CASE, `--` comments or quoted identifiers; these are refused with an error.
- Query time on tables with row-level security can hint at how many rows are hidden.
