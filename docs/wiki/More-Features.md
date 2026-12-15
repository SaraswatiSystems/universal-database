# More Features

[Home](index.md) · Previous: [Operations](Operations.md) · Next: [Practice Labs](Practice-Labs.md)

Smaller features that do not need a page of their own. All examples on this page run in order in one Python session.

```python
import time
from engine.database_engine import DatabaseEngine

db = DatabaseEngine(enable_views=True, enable_cache=True, enable_observability=True,
                    enable_streaming=True)
db.create_table("orders", {"id": int, "price": float, "qty": int})
db.insert_batch("orders", [
    {"id": 1, "price": 9.0, "qty": 3},
    {"id": 2, "price": 1.0, "qty": 1},
])
```

## JSON queries

`execute_json` takes MongoDB-style queries. It suits document-shaped data and programs that build queries as data.

```python
print(db.execute_json({"find": "orders", "filter": {"qty": {"$gte": 2}}}))
# [{'id': 1, 'price': 9.0, 'qty': 3}]

print(db.execute_json({"count": "orders"}))   # 2

print(db.execute_json({
    "aggregate": "orders",
    "pipeline": [{"$group": {"_id": None, "total": {"$sum": "$price"}}}],
}))
# [{'_id': None, 'total': 10.0}]
```

Operations: `find`, `insert`, `update`, `delete`, `count`, `aggregate`. Note that JSON-query writes skip the transaction journal, change feeds and CDC; use the Python API or SQL for writes that matter.

## Upsert from Python

`sql_upsert` inserts new rows and updates existing ones, matched on key columns, in one transaction.

```python
result = db.sql_upsert("orders", [
    {"id": 2, "price": 2.5, "qty": 1},    # exists: updated
    {"id": 3, "price": 4.0, "qty": 3},    # new: inserted
], ["id"])
print(result)   # {'inserted': 1, 'updated': 1, 'deleted': 0}
```

## Materialized views

A materialized view stores the result of a query. Reading it is fast because the work is already done.

```python
db.view_create("qty_counts", "SELECT qty, COUNT(*) AS n FROM orders GROUP BY qty",
               refresh_mode="MANUAL")
print(sorted((r["qty"], r["n"]) for r in db.view_query("qty_counts")))   # [(1, 1), (3, 2)]

db.insert("orders", {"id": 4, "price": 1.0, "qty": 3})
print(sorted((r["qty"], r["n"]) for r in db.view_query("qty_counts")))   # [(1, 1), (3, 2)]: stale

db.view_refresh("qty_counts")
print(sorted((r["qty"], r["n"]) for r in db.view_query("qty_counts")))   # [(1, 1), (3, 3)]
```

| `refresh_mode` | The view is recomputed |
|---|---|
| `ON_DEMAND` (default) | When you read it |
| `MANUAL` | Only when you call `view_refresh` |
| `ON_COMMIT` | After each committed write to a base table |
| `PERIODIC` | Every `refresh_interval_seconds` (needs `enable_background_tasks`) |

## Row expiry (TTL)

Name a column that holds an expiry time. Rows whose time has passed are deleted by `purge_expired_rows`, which a background task also calls.

```python
db.create_table("sessions", {"id": int, "expires": float})
db.insert("sessions", {"id": 1, "expires": time.time() - 5})      # already expired
db.insert("sessions", {"id": 2, "expires": time.time() + 500})

db.set_row_ttl("sessions", "expires")
print(db.purge_expired_rows("sessions"))            # 1
print([r["id"] for r in db.select("sessions")])     # [2]
```

Key-value entries can expire too: `db.kv_put(key, value, ttl=60)`.

## Key-value scans

```python
db.kv_put("user:1", {"name": "Asha"})
db.kv_put("user:2", {"name": "Ben"})
print(db.kv_scan(prefix="user:"))   # {'keys': ['user:1', 'user:2'], 'next': None}
```

`kv_scan` returns sorted keys in pages. Pass the `next` value back as `after` to get the following page.

## Cache

```python
db.cache_put("top_orders", [1, 3], ttl=60, tables=["orders"])
print(db.cache_get("top_orders"))    # [1, 3]

db.insert("orders", {"id": 5, "price": 3.0, "qty": 1})
print(db.cache_get("top_orders"))    # None: a write to 'orders' invalidated the entry
```

Always pass `tables` when you cache a query result. Without it, a write never invalidates the entry and you can read stale data until the TTL ends.

## Streams

An ingestion stream is an append-only buffer of records that a consumer reads by offset.

```python
db.stream_create_ingestion("clicks")
db.stream_ingest("clicks", [{"user": 1}, {"user": 2}])

batch = db.stream_consume("clicks", offset=0, limit=10)
print(batch["records"], batch["next_offset"])   # [{'user': 1}, {'user': 2}] 2

db.stream_ack("clicks", 1)   # records up to offset 1 are done and can be dropped
```

The same service handles chunked uploads of large files: `stream_start_upload`, `stream_upload_chunk`, `stream_complete_upload`.

## Metrics and traces

```python
db.record_metric("orders.created", 1)
print(db.get_metrics("orders.created")["orders.created"]["count"])   # 1

trace = db.start_trace("checkout")
# ... the work you want to time ...
db.end_trace(trace)
print(db.get_traces()[-1]["operation"])   # checkout
```

## Schema comparison

```python
diff = db.schema_diff("orders", {"id": int, "price": float, "note": str})
print(sorted(diff["added"]), sorted(diff["removed"]))   # ['note'] ['qty']
db.close()
```

`generate_migration` turns such a difference into migration steps.

## MVCC snapshot reads

With `enable_mvcc=True`, a read outside a transaction sees a consistent snapshot and does not wait for a writer that holds the table lock. `db.mvcc_stats()` reports the versions kept. See [Transactions](Transactions.md#isolation).

Next: [Practice Labs](Practice-Labs.md).
