# Getting Started

[Home](index.md) · Next: [Core Concepts](Core-Concepts.md)

## Requirements

- Python 3.12 or newer.
- Nothing else. `msgpack` and `zstandard` are optional extras.

## Install

Run from the repository root:

```bash
pip install .
```

This installs two commands: `udb` (the same as `python3 main.py`) and `udb-cli` (the same as `python3 db_cli.py`).

You can also skip the install and run everything from the repository root with `python3`. The examples in this wiki assume you start Python from the repository root, so that `import engine` works.

## Your first database

```python
from engine.database_engine import DatabaseEngine

db = DatabaseEngine(storage_type='memory')

db.create_table("users", {"id": int, "name": str, "email": str})
db.insert("users", {"id": 1, "name": "Alice", "email": "alice@example.com"})

print(db.select("users"))
# [{'id': 1, 'name': 'Alice', 'email': 'alice@example.com'}]
```

What happened:

1. `DatabaseEngine(storage_type='memory')` created a database that lives in memory. It disappears when the program ends.
2. `create_table` took a table name and a schema. The schema maps each column name to a Python type.
3. `insert` added one row, given as a dict.
4. `select` returned a list of dicts. Each dict is a copy, so changing it does not change the database.

## The same thing in SQL

```python
print(db.execute_sql("SELECT name FROM users WHERE id = ?", [1]))
# [{'name': 'Alice'}]
```

`?` is a parameter placeholder. Always pass values as parameters; do not build SQL by joining strings.

## Keep your data

Memory storage is lost on exit. Use file storage to keep data:

```python
with DatabaseEngine(storage_type='file', data_dir='./my_database') as store:
    if "products" not in store.list_tables():
        store.create_table("products", {"id": int, "name": str, "price": float})
    store.insert("products", {"id": 1, "name": "Laptop", "price": 999.99})
```

The `with` block closes the database at the end. Only one engine may open a data directory at a time; a second one raises `DataDirLockedError`. More in [Storage and Durability](Storage-and-Durability.md).

## Three ways to use the database

| Way | Command | Use it for |
|---|---|---|
| Python library | `from engine.database_engine import DatabaseEngine` | Programs and notebooks |
| Command line and shell | `python3 db_cli.py shell` | Trying things by hand, scripts, CSV import |
| HTTP gateway and Web UI | `python3 main.py serve` | Other languages, a browser UI |

Try the shell now:

```bash
python3 db_cli.py shell
```

```text
db> create-table users {"id": "int", "name": "str"}
db> insert users {"id": 1, "name": "Alice"}
db> sql SELECT * FROM users;
db> help
db> exit
```

And the built-in demo, which shows many features in one run:

```bash
python3 example_app.py
```

## Close the database

```python
db.close()
```

Call `close()` when you finish, or use `with DatabaseEngine(...) as db:`. For file storage this releases the lock on the data directory.

## Where next

- Do [Lab 1](Practice-Labs.md#lab-1-your-first-table) to practise what you just read.
- Read [Core Concepts](Core-Concepts.md) to see how the engines and feature flags fit together.
