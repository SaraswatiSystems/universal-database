# Constraints, Triggers and Procedures

[Home](index.md) · Previous: [Search and Indexes](Search-and-Indexes.md) · Next: [Security](Security.md)

All examples on this page run in order in one Python session.

```python
from engine.database_engine import DatabaseEngine
from services.data_plane.core.constraints.interface import ConstraintViolationError

db = DatabaseEngine(enable_constraints=True, enable_procedures=True)
db.create_table("orders", {"id": int, "total": float, "status": str})
db.create_table("order_log", {"order_id": int, "note": str})
```

## Constraints

A constraint is a rule the database checks on every write. A write that breaks the rule raises `ConstraintViolationError` and changes nothing.

```python
db.constraint_add_unique("orders", ["id"], constraint_name="orders_id_unique")
db.constraint_add_check("orders", "total > 0", constraint_name="total_positive")
db.constraint_set_default("orders", "status", "new")

db.insert("orders", {"id": 1, "total": 5.0, "status": "new"})

try:
    db.insert("orders", {"id": 2, "total": -1.0, "status": "new"})
except ConstraintViolationError as exc:
    print(exc)   # Check constraint 'total_positive' violated
```

| Rule | Python | SQL |
|---|---|---|
| Unique | `constraint_add_unique(t, [cols])` | `PRIMARY KEY`, `UNIQUE` |
| Check | `constraint_add_check(t, "expr")` | `CHECK (expr)` |
| Foreign key | `constraint_add_fk(...)` | `REFERENCES parent (col) ON DELETE CASCADE` |
| Default | `constraint_set_default(t, col, value)` | `DEFAULT value` |
| Remove | `constraint_remove(t, name)` | |

## Triggers

A trigger is code that runs when a row is inserted, updated or deleted.

```python
# AFTER trigger: write a log row for every new order
db.trigger_register(
    "orders", "log_new_order", "AFTER", "INSERT",
    "INSERT INTO order_log (order_id, note) VALUES (NEW.id, 'created');")

# BEFORE trigger: refuse very large orders
db.trigger_register(
    "orders", "limit_total", "BEFORE", "INSERT",
    "BEGIN IF NEW.total > 1000 THEN RAISE EXCEPTION 'order too large'; END IF; END;")

db.insert("orders", {"id": 3, "total": 20.0, "status": "new"})
print(db.select("order_log"))   # [{'order_id': 3, 'note': 'created'}]

try:
    db.insert("orders", {"id": 4, "total": 5000.0, "status": "new"})
except Exception as exc:
    print(type(exc).__name__)   # TriggerAbortError

print(db.trigger_list("orders"))   # ['log_new_order', 'limit_total']
```

Arguments: `trigger_register(table, name, timing, event, body, level='ROW', condition=None, ordering=0)`.

- `timing` is `'BEFORE'` or `'AFTER'`. `event` is `'INSERT'`, `'UPDATE'` or `'DELETE'`.
- In the body, `NEW.col` is the new row and `OLD.col` is the old row.
- A BEFORE trigger can change `NEW`. `RAISE EXCEPTION 'message'` cancels the write.
- `level='STATEMENT'` fires once per statement, not once per row.
- The trigger's SQL joins the transaction of the statement that fired it.

Manage with `trigger_disable`, `trigger_enable` and `trigger_drop`.

## Stored procedures

A procedure is a named block of PL/SQL-like code. It runs as one transaction.

```python
db.procedure_register(
    "ship_order",
    "BEGIN UPDATE orders SET status = 'shipped' WHERE id = :order_id; END;",
    params=[{"name": "order_id", "type": "INT", "mode": "IN"}])

db.procedure_call("ship_order", {"order_id": 1})
print(db.select("orders", {"id": 1})[0]["status"])   # shipped
print(db.procedure_exists("ship_order"))             # True
```

Parameters are read in the body as `:name`.

## User-defined functions

A UDF is a function you can call from Python and from SQL.

```python
db.udf_register(
    "with_tax", "BEGIN RETURN amount * 1.18; END;",
    params=[{"name": "amount", "type": "FLOAT"}], return_type="FLOAT")

print(db.udf_call("with_tax", [100.0]))                                   # 118.0
print(db.execute_sql("SELECT id, with_tax(total) AS gross FROM orders WHERE id = 1"))
db.close()
```

## Things to know

- `enable_procedures=True` turns on triggers, procedures and UDFs together. There is no separate trigger flag.
- On file storage, triggers, procedures and UDFs written as SQL or PL/SQL are saved in `procedures.json` and reloaded on reopen. Python callables are not saved.
- PL/SQL here is a subset: no `CASE`, no `--` comments, no quoted identifiers, no `CURSOR` or `RECORD`. These raise an error when you register the body.
- A trigger that fires itself too deeply raises `TriggerRecursionError`.
- `drop_table` also removes the table's triggers.

Practise: [Lab 5](Practice-Labs.md#lab-5-rules-that-protect-your-data) and [Lab 6](Practice-Labs.md#lab-6-an-audit-trail-with-triggers).
