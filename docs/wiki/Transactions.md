# Transactions

[Home](index.md) · Previous: [SQL Guide](SQL-Guide.md) · Next: [Storage and Durability](Storage-and-Durability.md)

A transaction groups several changes so that either all of them happen or none of them do.

All examples on this page run in order in one Python session.

## Python API

`begin_transaction` returns a transaction id. Pass it as `txn_id` to each call that belongs to the transaction.

```python
from engine.database_engine import DatabaseEngine
from services.data_plane.core.transaction.interface import IsolationLevel

db = DatabaseEngine(storage_type='memory')
db.create_table("accounts", {"id": int, "balance": int})
db.insert_batch("accounts", [{"id": 1, "balance": 100}, {"id": 2, "balance": 0}])

def transfer(src, dst, amount):
    txn = db.begin_transaction(isolation_level=IsolationLevel.SERIALIZABLE)
    try:
        src_row = db.select("accounts", {"id": src}, txn_id=txn)[0]
        dst_row = db.select("accounts", {"id": dst}, txn_id=txn)[0]
        if src_row["balance"] < amount:
            raise ValueError("not enough money")
        db.update("accounts", {"id": src}, {"balance": src_row["balance"] - amount}, txn_id=txn)
        db.update("accounts", {"id": dst}, {"balance": dst_row["balance"] + amount}, txn_id=txn)
        db.commit_transaction(txn)
    except Exception:
        db.rollback_transaction(txn)
        raise

transfer(1, 2, 40)
print(sorted(r["balance"] for r in db.select("accounts")))   # [40, 60]: account 1 has 60, account 2 has 40

try:
    transfer(1, 2, 500)
except ValueError as exc:
    print(exc)                                               # not enough money
print(sorted(r["balance"] for r in db.select("accounts")))   # [40, 60] (unchanged)
```

> The keyword is `txn_id`. `execute_sql` takes it too: `db.execute_sql("DELETE FROM accounts", txn_id=txn)`.

## SQL transactions

`BEGIN`, `COMMIT` and `ROLLBACK` open and close a transaction for the current thread. Statements in between join it automatically.

```python
db.execute_sql("BEGIN")
db.execute_sql("UPDATE accounts SET balance = balance - 10 WHERE id = 1")
db.execute_sql("SAVEPOINT before_mistake")
db.execute_sql("UPDATE accounts SET balance = 999999 WHERE id = 2")
db.execute_sql("ROLLBACK TO SAVEPOINT before_mistake")   # undo only the mistake
db.execute_sql("COMMIT")

print(sorted(r["balance"] for r in db.select("accounts")))   # [40, 50]: account 1 went from 60 to 50
```

## Isolation

You can ask for `READ_COMMITTED` (default), `REPEATABLE_READ` or `SERIALIZABLE`. In release 1.0.0 every level runs as table-level strict two-phase locking, which is at least as strong as the level you ask for:

- A transaction locks each table it touches.
- It keeps the locks until commit or rollback.
- A second transaction that needs the same table waits. If the wait is too long it gets a lock timeout; in a deadlock one transaction is chosen as the victim and fails.

With `enable_mvcc=True`, autocommit reads (reads outside a transaction) use snapshots, so they do not wait for writers.

## Statement atomicity

Each single statement is atomic even outside a transaction. If an insert fires a trigger and the trigger fails, the insert and everything the trigger did are rolled back together.

## Rules to remember

- Always end a transaction with commit or rollback. Use `try` and `except` as above.
- SQL DDL inside an explicit transaction raises `RuntimeError`.
- With file storage, an uncommitted transaction is rolled back after a crash, thanks to a durable undo journal.
- `commit_transaction` on an unknown id raises `KeyError`.

```python
db.close()
```

Practise: [Lab 4](Practice-Labs.md#lab-4-a-safe-money-transfer).
