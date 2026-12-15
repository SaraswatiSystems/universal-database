# Python API: Tables and CRUD

[Home](index.md) · Previous: [Core Concepts](Core-Concepts.md) · Next: [SQL Guide](SQL-Guide.md)

All examples on this page run in order in one Python session.

## Create a table

```python
from engine.database_engine import DatabaseEngine

db = DatabaseEngine(storage_type='memory')
db.create_table("users", {"id": int, "name": str, "age": int})

print(db.list_tables())          # ['users']
print(db.get_schema("users"))    # {'id': <class 'int'>, 'name': <class 'str'>, 'age': <class 'int'>}
```

Creating a table that already exists raises `ValueError`.

## Insert

```python
db.insert("users", {"id": 1, "name": "Alice", "age": 30})

count = db.insert_batch("users", [
    {"id": 2, "name": "Bob", "age": 25},
    {"id": 3, "name": "Cy", "age": 41},
])
print(count)   # 2
```

`insert_batch` is all-or-nothing: if one row fails, none are inserted.

## Select

A query can be nothing, a dict of equal values, or a function.

```python
print(db.select("users"))                           # every row
print(db.select("users", {"name": "Alice"}))        # rows where name == 'Alice'
print(db.select("users", lambda r: r["age"] < 28))  # rows where the function returns True
```

`select` returns copies. Changing a returned dict does not change the table.

## Update

`update(table, query, changes)` returns the number of rows changed.

```python
print(db.update("users", {"id": 1}, {"age": 31}))   # 1
```

## Delete

`delete(table, query)` returns the number of rows deleted.

```python
print(db.delete("users", lambda r: r["age"] > 40))  # 1
```

## Indexes

An index makes lookups by a column fast.

```python
db.create_index("users", "idx_name", ["name"])             # hash index (default)
print(db.find_by_index("users", "idx_name", "Bob"))
# [{'id': 2, 'name': 'Bob', 'age': 25}]

db.create_index("users", "idx_age", ["age"], index_type="btree")
```

More index types are in [Search and Indexes](Search-and-Indexes.md).

## Join two tables

```python
db.create_table("orders", {"order_id": int, "user_id": int, "total": float})
db.insert("orders", {"order_id": 10, "user_id": 1, "total": 99.5})

rows = db.join("users", "orders", "id", "user_id")           # inner hash join
print(rows)
# one merged row: Alice's columns plus order_id, user_id and total

rows = db.join("users", "orders", "id", "user_id", join_type="left")
print(len(rows))   # 2: Bob has no order but is kept
```

`join_type` is `'inner'`, `'left'`, `'right'` or `'full'`. `algorithm` is `'hash'` or `'merge'`. SQL joins are in the [SQL Guide](SQL-Guide.md#joins).

## Key-value store

A small key-value store is always available.

```python
db.kv_put("session:42", {"user": "alice"})
print(db.kv_get("session:42"))     # {'user': 'alice'}
print(db.kv_exists("session:42"))  # True

db.kv_put("otp", "1234", ttl=60)   # expires after 60 seconds
print(db.kv_keys())
db.kv_delete("otp")
```

## Table statistics and drop

```python
print(db.get_table_stats("users")["row_count"])   # 2
db.drop_table("orders")
db.close()
```

## Method summary

| Method | Returns |
|---|---|
| `create_table(name, schema, model_type='row', engine='row')` | `None` |
| `drop_table(name)` | |
| `list_tables()` | list of names |
| `get_schema(name)` | dict of column to type |
| `insert(table, row, txn_id=None)` | `None` |
| `insert_batch(table, rows)` | number inserted |
| `select(table, query=None, txn_id=None)` | list of dicts (copies) |
| `update(table, query, changes, txn_id=None)` | number updated |
| `delete(table, query, txn_id=None)` | number deleted |
| `create_index(table, name, keys, index_type='hash')` | `None` |
| `find_by_index(table, index_name, key)` | list of dicts |
| `join(left, right, left_key, right_key, join_type='inner', algorithm='hash')` | list of merged dicts |
| `execute_sql(sql, params=None, txn_id=None, timeout_s=None)` | rows, a count, or a status |

Practise: [Lab 1](Practice-Labs.md#lab-1-your-first-table) and [Lab 2](Practice-Labs.md#lab-2-query-update-delete).
