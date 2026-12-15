# Cheat Sheet

[Home](index.md) · [Practice Labs](Practice-Labs.md)

## Open and close

```text
from engine.database_engine import DatabaseEngine

db = DatabaseEngine()                                             # memory
db = DatabaseEngine(storage_type='file', data_dir='./data')       # durable
with DatabaseEngine(storage_type='file', data_dir='./data') as db: ...
db.close()
```

## Tables and rows

```text
db.create_table("t", {"id": int, "name": str})
db.insert("t", {"id": 1, "name": "a"})
db.insert_batch("t", [{...}, {...}])                 -> count
db.select("t")                                       -> list of dicts
db.select("t", {"name": "a"})
db.select("t", lambda r: r["id"] > 1)
db.update("t", {"id": 1}, {"name": "b"})             -> count
db.delete("t", {"id": 1})                            -> count
db.list_tables()   db.get_schema("t")   db.drop_table("t")
db.create_index("t", "idx", ["name"])   db.find_by_index("t", "idx", "a")
db.join("a", "b", "id", "a_id", join_type="left")
```

## SQL

```text
db.execute_sql("SELECT * FROM t WHERE id = ?", [1])
CREATE TABLE t (id INT PRIMARY KEY AUTOINCREMENT, name TEXT UNIQUE,
                qty INT CHECK (qty >= 0) DEFAULT 0,
                p_id INT REFERENCES p (id) ON DELETE CASCADE) USING row
INSERT INTO t (a, b) VALUES (1, 'x'), (2, 'y') RETURNING id
INSERT ... ON CONFLICT (id) DO UPDATE SET name = excluded.name
SELECT a, COUNT(*) AS n FROM t GROUP BY a HAVING COUNT(*) > 1 ORDER BY n DESC LIMIT 10
SELECT x.a AS a, y.b AS b FROM x INNER JOIN y ON x.id = y.x_id
WITH c AS (SELECT ...) SELECT ... FROM c
SELECT a, RANK() OVER (PARTITION BY g ORDER BY v DESC) AS r FROM t
ALTER TABLE t ADD COLUMN note TEXT        CREATE INDEX i ON t (a)
CREATE VIEW v AS SELECT ...               TRUNCATE TABLE t      DROP TABLE IF EXISTS t
SHOW TABLES    DESCRIBE t    SHOW INDEXES FROM t    EXPLAIN SELECT ...    VACUUM t
```

## Transactions

```text
txn = db.begin_transaction()
db.update("t", {...}, {...}, txn_id=txn)
db.execute_sql("...", txn_id=txn)
db.commit_transaction(txn)        db.rollback_transaction(txn)

BEGIN    SAVEPOINT s    ROLLBACK TO SAVEPOINT s    COMMIT    ROLLBACK
```

## Feature flags

```text
enable_constraints        PRIMARY KEY, UNIQUE, CHECK, FOREIGN KEY, DEFAULT
enable_schema_evolution   ALTER TABLE
enable_procedures         triggers, procedures and UDFs
enable_views              CREATE VIEW, view_create / view_query
enable_fts                fts_* methods
enable_security           RLS and column masking
enable_admin              users, grants, backups, health
enable_cdc                cdc_* methods
enable_column_store       cs_* methods
enable_time_series        ts_* methods
enable_vector_index       vector_* methods (set vector_dimension)
enable_blob               blob_* methods
enable_optimizer          explain_query
enable_mvcc               snapshot reads
```

## Rules, triggers, procedures

```text
db.constraint_add_unique("t", ["id"])
db.constraint_add_check("t", "qty >= 0", constraint_name="qty_ok")
db.constraint_set_default("t", "status", "new")
db.trigger_register("t", "name", "AFTER", "INSERT", "INSERT INTO log (x) VALUES (NEW.id);")
db.procedure_register("p", "BEGIN UPDATE t SET a = :v WHERE id = :id; END;",
                      params=[{"name": "id", "type": "INT", "mode": "IN"}, ...])
db.procedure_call("p", {"id": 1, "v": 2})
db.udf_register("f", "BEGIN RETURN x * 2; END;", params=[{"name": "x", "type": "INT"}])
```

## Other engines

```text
db.cs_create_table("s", {...})   db.cs_insert_batch("s", rows)   db.cs_aggregate("s", "col", "sum", group_by="g")
db.ts_write_point("m", ts, value, {"tag": "v"})   db.ts_aggregate("m", start, end, aggregation="avg")
db.vector_add("id", [..], {...})   db.vector_search([..], k=5)
db.blob_put("id", b"...")   db.blob_get("id")   db.blob_list()
db.kv_put("k", value, ttl=60)   db.kv_get("k")   db.kv_delete("k")
db.fts_index_table("t", ["title", "body"], "id")   db.fts_search("a AND b")
```

## Security

```text
db.security_add_rls_policy("t", "policy", column="owner", match="user")
db.security_add_column_policy("t", "col", masking_type="FULL", allowed_roles={"hr"})
with db.as_user("alice", roles={"analyst"}): db.select("t")
db.user_create("u", "password")   db.user_authenticate("u", "password")
```

## Operations

```text
b = db.backup_create()   db.backup_verify(b["backup_id"])   db.backup_restore(b["backup_id"])
db.enable_cdc("t")   db.cdc_subscribe("s", ["t"])   db.cdc_poll("s")   db.cdc_ack("s", lsn)
db.checkpoint()   db.get_stats()   db.profile_query(sql)
```

## Command line

```text
python3 db_cli.py --data-dir ./data shell
python3 db_cli.py --data-dir ./data sql "SELECT * FROM t"
python3 db_cli.py --data-dir ./data import t file.csv        (or export)
python3 main.py --storage-type file --data-dir ./data serve --port 8080
python3 main.py version | demo | bench | status
curl -H "Authorization: Bearer $DB_GATEWAY_TOKEN" -X POST localhost:8080/sql -d '{"query": "SELECT 1 AS one"}'
```

## Errors you will meet

| Error | Meaning |
|---|---|
| `DataDirLockedError` | The data directory is open in another engine |
| `ConstraintViolationError` | A UNIQUE, CHECK or FOREIGN KEY rule was broken |
| `TriggerAbortError` | A trigger ran `RAISE EXCEPTION` |
| `PermissionError` | The bound principal may not do this |
| `RuntimeError: ... not enabled` | Pass the feature flag named in the message |
| `RuntimeError: DDL not allowed inside an explicit transaction` | Commit first, then run the DDL |
| `TypeError: Field 'x' expects ...` | The value does not match the column type |
