# SQL Guide

[Home](index.md) · Previous: [Python API](Python-API.md) · Next: [Transactions](Transactions.md)

Run SQL with `db.execute_sql(sql, params)`. A SELECT returns a list of dicts. INSERT, UPDATE and DELETE return the number of rows changed. DDL returns a short status row.

All examples on this page run in order in one Python session.

## Create tables

Constraint clauses need `enable_constraints=True`. `ALTER TABLE` needs `enable_schema_evolution=True`. `CREATE VIEW` needs `enable_views=True`.

```python
from engine.database_engine import DatabaseEngine

db = DatabaseEngine(enable_constraints=True, enable_schema_evolution=True, enable_views=True)

db.execute_sql("CREATE TABLE dept (id INT PRIMARY KEY, name TEXT UNIQUE)")
db.execute_sql("""
    CREATE TABLE emp (
        id INT PRIMARY KEY AUTOINCREMENT,
        name TEXT,
        dept_id INT REFERENCES dept (id) ON DELETE CASCADE,
        salary INT CHECK (salary >= 0) DEFAULT 0
    )
""")
print(db.execute_sql("SHOW TABLES"))
print(db.execute_sql("DESCRIBE emp"))
```

Add `USING row`, `USING column`, `USING lsm` or `USING btree` after the column list to pick the table engine.

## Insert

```python
db.execute_sql("INSERT INTO dept (id, name) VALUES (1, 'eng'), (2, 'ops')")
db.execute_sql(
    "INSERT INTO emp (name, dept_id, salary) VALUES ('ann', 1, 100), ('bo', 1, 200), ('cat', 2, 50)")

# RETURNING gives back columns of the new rows
print(db.execute_sql("INSERT INTO emp (name, dept_id, salary) VALUES (?, ?, ?) RETURNING name, salary",
                     ["dan", 2, 75]))
# [{'name': 'dan', 'salary': 75}]
```

## Parameters

Use `?` for every value that comes from outside your program.

```python
print(db.execute_sql("SELECT name FROM emp WHERE salary > ? ORDER BY name", [80]))
# [{'name': 'ann'}, {'name': 'bo'}]
```

## Filter, sort and limit

```python
db.execute_sql("SELECT * FROM emp WHERE name LIKE 'a%' AND salary BETWEEN 50 AND 150")
db.execute_sql("SELECT * FROM emp WHERE dept_id IN (1, 2) OR name IS NOT NULL")
db.execute_sql("SELECT DISTINCT dept_id FROM emp")
print(db.execute_sql("SELECT name FROM emp ORDER BY salary DESC LIMIT 2"))
# [{'name': 'bo'}, {'name': 'ann'}]
```

## Expressions and functions

```python
print(db.execute_sql("""
    SELECT UPPER(name) AS shout,
           name || '!' AS excited,
           CAST(salary AS TEXT) AS salary_text,
           CASE WHEN salary >= 100 THEN 'high' ELSE 'low' END AS band
    FROM emp WHERE id = 1
"""))
# [{'shout': 'ANN', 'excited': 'ann!', 'salary_text': '100', 'band': 'high'}]
```

## Aggregates

```python
print(db.execute_sql("SELECT COUNT(*) AS n, AVG(salary) AS avg_salary FROM emp"))

print(db.execute_sql("""
    SELECT dept_id, COUNT(*) AS n, SUM(salary) AS total
    FROM emp
    GROUP BY dept_id
    HAVING COUNT(*) >= 2
    ORDER BY total DESC
"""))
# [{'dept_id': 1, 'n': 2, 'total': 300}, {'dept_id': 2, 'n': 2, 'total': 125}]
```

## Joins

```python
print(db.execute_sql("""
    SELECT d.name, e.name
    FROM emp e
    INNER JOIN dept d ON e.dept_id = d.id
    WHERE e.salary > 90
"""))
# [{'d.name': 'eng', 'e.name': 'ann'}, {'d.name': 'eng', 'e.name': 'bo'}]
```

Columns chosen with a table alias keep the alias in the result key (`'d.name'`). Give them an `AS` name if you want plain keys. `LEFT JOIN` and `JOIN ... USING (col)` also work.

## Subqueries and CTEs

```python
print(db.execute_sql(
    "SELECT name FROM emp WHERE dept_id IN (SELECT id FROM dept WHERE name = 'ops') ORDER BY name"))
# [{'name': 'cat'}, {'name': 'dan'}]

print(db.execute_sql("""
    WITH rich AS (SELECT * FROM emp WHERE salary > 60)
    SELECT name FROM rich ORDER BY name
"""))

print(db.execute_sql("""
    WITH RECURSIVE counter(n) AS (
        SELECT 1 UNION ALL SELECT n + 1 FROM counter WHERE n < 5
    )
    SELECT n FROM counter
"""))
# [{'n': 1}, {'n': 2}, {'n': 3}, {'n': 4}, {'n': 5}]
```

## Window functions

```python
print(db.execute_sql("""
    SELECT name, salary,
           RANK() OVER (PARTITION BY dept_id ORDER BY salary DESC) AS rank_in_dept
    FROM emp
"""))
```

## Update, delete and upsert

```python
print(db.execute_sql("UPDATE emp SET salary = salary + 10 WHERE name = 'cat'"))   # 1

# Upsert: insert, or update when the key already exists
db.execute_sql("""
    INSERT INTO dept (id, name) VALUES (1, 'engineering')
    ON CONFLICT (id) DO UPDATE SET name = excluded.name
""")
print(db.execute_sql("SELECT name FROM dept WHERE id = 1"))   # [{'name': 'engineering'}]

# The foreign key has ON DELETE CASCADE, so this also deletes the ops employees
print(db.execute_sql("DELETE FROM dept WHERE id = 2"))        # 1
print(db.execute_sql("SELECT COUNT(*) AS n FROM emp"))        # [{'n': 2}]
```

## Constraint errors

```python
from services.data_plane.core.constraints.interface import ConstraintViolationError

try:
    db.execute_sql("INSERT INTO emp (name, dept_id, salary) VALUES ('eve', 1, -5)")
except ConstraintViolationError as exc:
    print(exc)   # Check constraint 'chk_emp_0' violated
```

## Change a table

```python
db.execute_sql("ALTER TABLE emp ADD COLUMN note TEXT")
db.execute_sql("CREATE INDEX idx_salary ON emp (salary)")
print(db.execute_sql("SHOW INDEXES FROM emp"))
db.execute_sql("DROP INDEX idx_salary ON emp")
```

`ALTER TABLE` also supports `DROP COLUMN`, `RENAME COLUMN`, `ADD CONSTRAINT ... UNIQUE (...)` and `ADD CONSTRAINT ... FOREIGN KEY (...) REFERENCES ...`. `TRUNCATE TABLE t` deletes every row and `DROP TABLE IF EXISTS t` removes the table.

## Views

```python
db.execute_sql("CREATE VIEW well_paid AS SELECT name, salary FROM emp WHERE salary >= 200")
print(db.execute_sql("SELECT * FROM well_paid"))   # [{'name': 'bo', 'salary': 200}]
```

## JSON columns

```python
db.create_table("docs", {"id": int, "body": dict}, model_type="document")
db.insert("docs", {"id": 1, "body": {"author": {"name": "Ann"}}})

print(db.execute_sql("SELECT body->'author'->>'name' AS author FROM docs"))       # [{'author': 'Ann'}]
print(db.execute_sql("SELECT JSON_EXTRACT(body, '$.author.name') AS a FROM docs"))  # [{'a': 'Ann'}]
```

## See the plan

```python
print(db.execute_sql("EXPLAIN SELECT * FROM emp WHERE salary > 100"))
db.close()
```

## Things to know

- SQL DDL (CREATE, ALTER, DROP) inside an explicit transaction raises `RuntimeError`.
- `''` escapes a quote inside a string literal.
- In 1.0.0, `RETURNING` gives `None` for an `AUTOINCREMENT` column that the statement did not supply. Select the row afterwards to read its generated id.
- `SHOW INDEXES` needs a table: `SHOW INDEXES FROM emp`.
- `EXPLAIN` shows the plan. `EXPLAIN ANALYZE` is not accepted by `execute_sql` in 1.0.0; use `db.profile_query(sql)` to time a query.
- An aggregate without `AS` is keyed by its text, for example `'COUNT(*)'`.
- PL/SQL bodies (triggers and procedures) have no `CASE`, `--` comments or quoted identifiers.

Practise: [Lab 3](Practice-Labs.md#lab-3-sql-reporting).
