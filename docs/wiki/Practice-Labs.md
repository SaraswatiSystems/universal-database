# Practice Labs

[Home](index.md) · [Cheat Sheet](Cheat-Sheet.md)

Ten labs, from beginner to advanced. Each lab has a goal, tasks, a way to check your work, and a hidden solution.

## How to use the labs

1. Open a terminal in the repository root.
2. Make a file such as `lab1.py`, or start `python3` and type as you go.
3. Try every task before you open the solution. Use the linked guide and the [Cheat Sheet](Cheat-Sheet.md).
4. Run the "Check yourself" lines. If no `AssertionError` appears, you are right.

Every solution was run against release 1.0.0. Each one is a complete program.

| Lab | Topic | Level | Guide |
|---|---|---|---|
| 1 | Your first table | Beginner | [Python API](Python-API.md) |
| 2 | Query, update, delete | Beginner | [Python API](Python-API.md) |
| 3 | SQL reporting | Beginner | [SQL Guide](SQL-Guide.md) |
| 4 | A safe money transfer | Intermediate | [Transactions](Transactions.md) |
| 5 | Rules that protect your data | Intermediate | [Constraints, Triggers and Procedures](Constraints-Triggers-Procedures.md) |
| 6 | An audit trail with triggers | Intermediate | [Constraints, Triggers and Procedures](Constraints-Triggers-Procedures.md) |
| 7 | A tiny search engine | Advanced | [Search and Indexes](Search-and-Indexes.md), [Specialised Engines](Specialised-Engines.md) |
| 8 | A multi-tenant table | Advanced | [Security](Security.md) |
| 9 | A recommendation engine with vectors | Advanced | [Specialised Engines](Specialised-Engines.md#vectors-similarity-search) |
| 10 | Monitor a server with time-series | Advanced | [Specialised Engines](Specialised-Engines.md#time-series-metrics-over-time) |

---

## Lab 1: Your first table

**Goal:** create a table, add rows, read them back.

**Tasks**

1. Create an in-memory database.
2. Create a table `books` with columns `id` (int), `title` (str), `year` (int).
3. Insert one book with `insert`, then two more with one `insert_batch` call.
4. Print all books.

**Check yourself**

```text
assert len(db.select("books")) == 3
assert db.list_tables() == ["books"]
```

<details markdown="1">
<summary>Hint</summary>

The schema is a dict from column name to Python type: `{"id": int, ...}`. `insert_batch` takes a list of dicts.

</details>

<details markdown="1">
<summary>Solution</summary>

```python
from engine.database_engine import DatabaseEngine

db = DatabaseEngine(storage_type='memory')
db.create_table("books", {"id": int, "title": str, "year": int})

db.insert("books", {"id": 1, "title": "Dune", "year": 1965})
db.insert_batch("books", [
    {"id": 2, "title": "Neuromancer", "year": 1984},
    {"id": 3, "title": "Snow Crash", "year": 1992},
])

print(db.select("books"))
assert len(db.select("books")) == 3
assert db.list_tables() == ["books"]
db.close()
```

</details>

---

## Lab 2: Query, update, delete

**Goal:** find, change and remove rows with the Python API.

**Setup:** the `books` table from Lab 1 with the same three books.

**Tasks**

1. Select the books published before 1990, using a function as the query.
2. Select the book whose title is `Dune`, using a dict as the query.
3. Change the year of `Dune` to 1966. Check that `update` returns 1.
4. Delete every book published after 1990. Check that `delete` returns 1.
5. Create an index on `title` and use it to find `Neuromancer`.

**Check yourself**

```text
assert sorted(b["title"] for b in db.select("books")) == ["Dune", "Neuromancer"]
assert db.select("books", {"title": "Dune"})[0]["year"] == 1966
```

<details markdown="1">
<summary>Hint</summary>

A function query looks like `lambda r: r["year"] < 1990`. The index calls are `create_index(table, index_name, [column])` and `find_by_index(table, index_name, value)`.

</details>

<details markdown="1">
<summary>Solution</summary>

```python
from engine.database_engine import DatabaseEngine

db = DatabaseEngine(storage_type='memory')
db.create_table("books", {"id": int, "title": str, "year": int})
db.insert_batch("books", [
    {"id": 1, "title": "Dune", "year": 1965},
    {"id": 2, "title": "Neuromancer", "year": 1984},
    {"id": 3, "title": "Snow Crash", "year": 1992},
])

old = db.select("books", lambda r: r["year"] < 1990)
assert len(old) == 2

dune = db.select("books", {"title": "Dune"})
assert dune[0]["id"] == 1

assert db.update("books", {"title": "Dune"}, {"year": 1966}) == 1
assert db.delete("books", lambda r: r["year"] > 1990) == 1

db.create_index("books", "idx_title", ["title"])
assert db.find_by_index("books", "idx_title", "Neuromancer")[0]["id"] == 2

assert sorted(b["title"] for b in db.select("books")) == ["Dune", "Neuromancer"]
assert db.select("books", {"title": "Dune"})[0]["year"] == 1966
db.close()
```

</details>

---

## Lab 3: SQL reporting

**Goal:** answer business questions with SQL.

**Setup**

```python
from engine.database_engine import DatabaseEngine

db = DatabaseEngine(enable_constraints=True)
db.execute_sql("CREATE TABLE customers (id INT PRIMARY KEY, name TEXT, city TEXT)")
db.execute_sql("CREATE TABLE orders (id INT PRIMARY KEY, customer_id INT, total INT, status TEXT)")
db.execute_sql("""INSERT INTO customers (id, name, city) VALUES
    (1, 'Asha', 'Patna'), (2, 'Ben', 'Delhi'), (3, 'Chen', 'Patna')""")
db.execute_sql("""INSERT INTO orders (id, customer_id, total, status) VALUES
    (1, 1, 500, 'paid'), (2, 1, 300, 'paid'), (3, 2, 700, 'paid'),
    (4, 2, 100, 'cancelled'), (5, 3, 50, 'paid')""")
```

**Tasks**

1. List the names of customers in a city given as a parameter (`'Patna'`), sorted by name.
2. Count the paid orders and sum their totals.
3. For each customer, show the name and the sum of their **paid** orders, highest first. Name the columns `name` and `spent`.
4. Show only customers who spent more than 600.
5. Rank the paid orders by total, highest first, with a window function.
6. Use `ON CONFLICT` to change the city of customer 2 to `'Mumbai'` with an INSERT statement.

**Check yourself**

```text
Task 1 returns [{'name': 'Asha'}, {'name': 'Chen'}]
Task 2 returns [{'n': 4, 'total': 1550}]
Task 3 returns Asha 800, Ben 700, Chen 50
Task 4 returns Asha and Ben
```

<details markdown="1">
<summary>Hint</summary>

Task 3 needs `INNER JOIN ... ON`, `WHERE status = 'paid'`, `GROUP BY` and `ORDER BY spent DESC`. Give joined columns an `AS` name. Task 4 adds `HAVING SUM(o.total) > 600`.

</details>

<details markdown="1">
<summary>Solution</summary>

```python
r1 = db.execute_sql("SELECT name FROM customers WHERE city = ? ORDER BY name", ["Patna"])
assert r1 == [{"name": "Asha"}, {"name": "Chen"}]

r2 = db.execute_sql("SELECT COUNT(*) AS n, SUM(total) AS total FROM orders WHERE status = 'paid'")
assert r2 == [{"n": 4, "total": 1550}]

r3 = db.execute_sql("""
    SELECT c.name AS name, SUM(o.total) AS spent
    FROM orders o INNER JOIN customers c ON o.customer_id = c.id
    WHERE o.status = 'paid'
    GROUP BY c.name
    ORDER BY spent DESC
""")
assert [(r["name"], r["spent"]) for r in r3] == [("Asha", 800), ("Ben", 700), ("Chen", 50)]

r4 = db.execute_sql("""
    SELECT c.name AS name, SUM(o.total) AS spent
    FROM orders o INNER JOIN customers c ON o.customer_id = c.id
    WHERE o.status = 'paid'
    GROUP BY c.name
    HAVING SUM(o.total) > 600
    ORDER BY spent DESC
""")
assert [r["name"] for r in r4] == ["Asha", "Ben"]

r5 = db.execute_sql("""
    SELECT id, total, RANK() OVER (ORDER BY total DESC) AS position
    FROM orders WHERE status = 'paid'
""")
assert {r["id"]: r["position"] for r in r5} == {3: 1, 1: 2, 2: 3, 5: 4}

db.execute_sql("""
    INSERT INTO customers (id, name, city) VALUES (2, 'Ben', 'Mumbai')
    ON CONFLICT (id) DO UPDATE SET city = excluded.city
""")
assert db.execute_sql("SELECT city FROM customers WHERE id = 2") == [{"city": "Mumbai"}]
db.close()
```

</details>

---

## Lab 4: A safe money transfer

**Goal:** use a transaction so that a transfer either fully happens or does not happen at all.

**Tasks**

1. Create a table `accounts` (`id` int, `balance` int) with account 1 holding 100 and account 2 holding 0.
2. Write `transfer(src, dst, amount)`. It must run in one transaction, raise `ValueError` if the source has too little money, and roll back on any error.
3. Transfer 30 from account 1 to account 2.
4. Try to transfer 1000. Catch the error and show that no balance changed.
5. With SQL only: begin a transaction, take 10 from account 1, set a savepoint, set account 2 to 0, roll back to the savepoint, commit.

**Check yourself**

```text
After task 3: balances are 70 and 30
After task 4: balances are still 70 and 30
After task 5: balances are 60 and 30
```

<details markdown="1">
<summary>Hint</summary>

`txn = db.begin_transaction()` returns an id. Pass `txn_id=txn` to `select` and `update`. End with `commit_transaction(txn)` in the `try` and `rollback_transaction(txn)` in the `except`.

</details>

<details markdown="1">
<summary>Solution</summary>

```python
from engine.database_engine import DatabaseEngine

db = DatabaseEngine(storage_type='memory')
db.create_table("accounts", {"id": int, "balance": int})
db.insert_batch("accounts", [{"id": 1, "balance": 100}, {"id": 2, "balance": 0}])

def balances():
    return {r["id"]: r["balance"] for r in db.select("accounts")}

def transfer(src, dst, amount):
    txn = db.begin_transaction()
    try:
        have = db.select("accounts", {"id": src}, txn_id=txn)[0]["balance"]
        if have < amount:
            raise ValueError("not enough money")
        other = db.select("accounts", {"id": dst}, txn_id=txn)[0]["balance"]
        db.update("accounts", {"id": src}, {"balance": have - amount}, txn_id=txn)
        db.update("accounts", {"id": dst}, {"balance": other + amount}, txn_id=txn)
        db.commit_transaction(txn)
    except Exception:
        db.rollback_transaction(txn)
        raise

transfer(1, 2, 30)
assert balances() == {1: 70, 2: 30}

try:
    transfer(1, 2, 1000)
    raise AssertionError("the transfer should have failed")
except ValueError:
    pass
assert balances() == {1: 70, 2: 30}

db.execute_sql("BEGIN")
db.execute_sql("UPDATE accounts SET balance = balance - 10 WHERE id = 1")
db.execute_sql("SAVEPOINT sp")
db.execute_sql("UPDATE accounts SET balance = 0 WHERE id = 2")
db.execute_sql("ROLLBACK TO SAVEPOINT sp")
db.execute_sql("COMMIT")
assert balances() == {1: 60, 2: 30}
db.close()
```

</details>

**Go further:** change `transfer` so that the second `update` raises an error on purpose. Check that the first update is undone.

---

## Lab 5: Rules that protect your data

**Goal:** make the database refuse bad data.

**Tasks**

1. Create an engine with constraints enabled.
2. With SQL, create `authors` (`id` primary key, `name` unique) and `books` (`id` primary key with autoincrement, `title`, `author_id` that references `authors (id)` with `ON DELETE CASCADE`, `price` that must be 0 or more and defaults to 0).
3. Insert one author and two books. Do not give the book ids.
4. Show that each of these fails with `ConstraintViolationError`: a negative price, a book for an author that does not exist, a second author with the same name.
5. Delete the author. Show that the books are deleted too.

**Check yourself**

```text
After task 3: the book ids are 1 and 2
After task 4: there are still exactly 2 books and 1 author
After task 5: there are 0 books
```

<details markdown="1">
<summary>Hint</summary>

`from services.data_plane.core.constraints.interface import ConstraintViolationError`. The column clause is `author_id INT REFERENCES authors (id) ON DELETE CASCADE`.

</details>

<details markdown="1">
<summary>Solution</summary>

```python
from engine.database_engine import DatabaseEngine
from services.data_plane.core.constraints.interface import ConstraintViolationError

db = DatabaseEngine(enable_constraints=True)
db.execute_sql("CREATE TABLE authors (id INT PRIMARY KEY, name TEXT UNIQUE)")
db.execute_sql("""
    CREATE TABLE books (
        id INT PRIMARY KEY AUTOINCREMENT,
        title TEXT,
        author_id INT REFERENCES authors (id) ON DELETE CASCADE,
        price INT CHECK (price >= 0) DEFAULT 0
    )
""")

db.execute_sql("INSERT INTO authors (id, name) VALUES (1, 'Herbert')")
db.execute_sql("INSERT INTO books (title, author_id, price) VALUES ('Dune', 1, 20), ('Dune Messiah', 1, 15)")
assert sorted(r["id"] for r in db.select("books")) == [1, 2]

bad_statements = [
    "INSERT INTO books (title, author_id, price) VALUES ('Bad', 1, -1)",
    "INSERT INTO books (title, author_id, price) VALUES ('Orphan', 99, 5)",
    "INSERT INTO authors (id, name) VALUES (2, 'Herbert')",
]
for sql in bad_statements:
    try:
        db.execute_sql(sql)
        raise AssertionError("should have failed: " + sql)
    except ConstraintViolationError as exc:
        print("refused:", exc)

assert len(db.select("books")) == 2 and len(db.select("authors")) == 1

db.execute_sql("DELETE FROM authors WHERE id = 1")
assert db.select("books") == []
db.close()
```

</details>

---

## Lab 6: An audit trail with triggers

**Goal:** record every price change automatically, and wrap a business action in a stored procedure.

**Tasks**

1. Create an engine with constraints and procedures enabled (`enable_procedures=True` also turns on triggers).
2. Create `products` (`id` int, `name` str, `price` int) and `price_log` (`product_id` int, `old_price` int, `new_price` int).
3. Register an AFTER UPDATE trigger on `products` that inserts a row into `price_log` with the old and the new price.
4. Register a BEFORE UPDATE trigger that refuses a negative price with `RAISE EXCEPTION`.
5. Register a procedure `discount(pid, amount)` that lowers one product's price by `amount`.
6. Insert a product priced 100. Call `discount` with 30. Then try a discount of 500.

**Check yourself**

```text
After the first discount: the price is 70 and price_log has one row (100 -> 70)
After the failed discount: the price is still 70 and price_log still has one row
```

<details markdown="1">
<summary>Hint</summary>

In a trigger body use `OLD.price` and `NEW.price`. In a procedure body use `:pid` and `:amount`. The engine flag `enable_procedures=True` turns on both triggers and procedures.

</details>

<details markdown="1">
<summary>Solution</summary>

```python
from engine.database_engine import DatabaseEngine

db = DatabaseEngine(enable_constraints=True, enable_procedures=True)
db.create_table("products", {"id": int, "name": str, "price": int})
db.create_table("price_log", {"product_id": int, "old_price": int, "new_price": int})

db.trigger_register(
    "products", "log_price", "AFTER", "UPDATE",
    "INSERT INTO price_log (product_id, old_price, new_price) VALUES (NEW.id, OLD.price, NEW.price);")

db.trigger_register(
    "products", "no_negative_price", "BEFORE", "UPDATE",
    "BEGIN IF NEW.price < 0 THEN RAISE EXCEPTION 'price cannot be negative'; END IF; END;")

db.procedure_register(
    "discount",
    "BEGIN UPDATE products SET price = price - :amount WHERE id = :pid; END;",
    params=[{"name": "pid", "type": "INT", "mode": "IN"},
            {"name": "amount", "type": "INT", "mode": "IN"}])

db.insert("products", {"id": 1, "name": "Lamp", "price": 100})

db.procedure_call("discount", {"pid": 1, "amount": 30})
assert db.select("products")[0]["price"] == 70
assert db.select("price_log") == [{"product_id": 1, "old_price": 100, "new_price": 70}]

try:
    db.procedure_call("discount", {"pid": 1, "amount": 500})
    raise AssertionError("the discount should have been refused")
except AssertionError:
    raise
except Exception as exc:
    print("refused:", type(exc).__name__)

assert db.select("products")[0]["price"] == 70
assert len(db.select("price_log")) == 1
db.close()
```

</details>

**Why the log stays clean:** the procedure runs as one transaction. When the BEFORE trigger raises, everything the call did is rolled back.

---

## Lab 7: A tiny search engine

**Goal:** search the same documents by keyword and by similarity.

**Tasks**

1. Create an engine with full-text search, constraints and a vector index of dimension 3.
2. Create `notes` (`id` primary key, `title`, `body`) and insert:
   - 1, `Pasta`, `Boil water and cook the pasta with tomato sauce`
   - 2, `Python`, `Write a function and test the code`
   - 3, `Pizza`, `Bake the dough with tomato sauce and cheese`
3. Index `title` and `body` for full-text search, keyed by `id`.
4. Find the notes that contain both `tomato` and `sauce`. Find the notes that contain `code`.
5. Add one vector per note. Use these hand-made vectors, where the three numbers mean (cooking, programming, baking): note 1 `[1, 0, 0.2]`, note 2 `[0, 1, 0]`, note 3 `[0.8, 0, 0.9]`.
6. Find the two notes most similar to the query vector `[1, 0, 0]`.
7. Insert a fourth note about `tomato soup` and show that keyword search finds it without re-indexing.

**Check yourself**

```text
Task 4: keys [1, 3] for tomato AND sauce; [2] for code
Task 6: note 1 first, then note 3
Task 7: searching 'soup' returns key 4
```

<details markdown="1">
<summary>Hint</summary>

`fts_index_table(table, [columns], key_column)`, `fts_search("a AND b")`. Each hit has a `key`. `vector_add(id, vector, metadata)` and `vector_search(vector, k=2)`; each hit has a `vector_id`.

</details>

<details markdown="1">
<summary>Solution</summary>

```python
from engine.database_engine import DatabaseEngine

db = DatabaseEngine(enable_fts=True, enable_constraints=True,
                    enable_vector_index=True, vector_dimension=3)
db.execute_sql("CREATE TABLE notes (id INT PRIMARY KEY, title TEXT, body TEXT)")
db.execute_sql("""INSERT INTO notes (id, title, body) VALUES
    (1, 'Pasta', 'Boil water and cook the pasta with tomato sauce'),
    (2, 'Python', 'Write a function and test the code'),
    (3, 'Pizza', 'Bake the dough with tomato sauce and cheese')""")

assert db.fts_index_table("notes", ["title", "body"], "id") == 3

assert sorted(h["key"] for h in db.fts_search("tomato AND sauce")) == [1, 3]
assert [h["key"] for h in db.fts_search("code")] == [2]

db.vector_add("note1", [1, 0, 0.2], {"id": 1})
db.vector_add("note2", [0, 1, 0], {"id": 2})
db.vector_add("note3", [0.8, 0, 0.9], {"id": 3})

hits = db.vector_search([1, 0, 0], k=2)
assert [h["vector_id"] for h in hits] == ["note1", "note3"]

db.insert("notes", {"id": 4, "title": "Soup", "body": "A warm tomato soup"})
assert [h["key"] for h in db.fts_search("soup")] == [4]
db.close()
```

</details>

**Think about it:** keyword search found the pizza note for "tomato sauce" because the words match. Vector search found it for a "cooking" query because the meaning is close, even with no shared word. Real systems often combine both.

---

## Lab 8: A multi-tenant table

**Goal:** let several customers share one table without seeing each other's rows, and hide a sensitive column.

**Tasks**

1. Create an engine with security and admin enabled.
2. Create `invoices` (`id` int, `owner` str, `amount` int, `card` str) and insert two invoices for `acme` and one for `globex`.
3. Add a row-level security policy so that a user sees only rows where `owner` equals the user name.
4. Mask the `card` column fully for everyone except the role `billing`.
5. As `acme` with role `user`: select all invoices.
6. As `acme` with role `billing`: select all invoices.
7. As `globex` with role `user`: try to delete **all** invoices with SQL (`DELETE FROM invoices`). Then, as the trusted caller, count what is left.

**Check yourself**

```text
Task 5: two rows, card shows '***'
Task 6: two rows, card shows the real number
Task 7: the delete returns 1; the two acme invoices are still there
```

<details markdown="1">
<summary>Hint</summary>

`security_add_rls_policy(table, policy_name, column="owner", match="user")`, `security_add_column_policy(table, column, masking_type="FULL", allowed_roles={...})`, and `with db.as_user(name, roles={...}):`. On a table with a masked column, a user who cannot see that column may not pass a Python function as the query (it raises `PermissionError`), because the function could read the hidden value. Use SQL or a dict query.

</details>

<details markdown="1">
<summary>Solution</summary>

```python
from engine.database_engine import DatabaseEngine

db = DatabaseEngine(enable_security=True, enable_admin=True)
db.create_table("invoices", {"id": int, "owner": str, "amount": int, "card": str})
db.insert_batch("invoices", [
    {"id": 1, "owner": "acme", "amount": 100, "card": "4111-1111"},
    {"id": 2, "owner": "acme", "amount": 250, "card": "4111-2222"},
    {"id": 3, "owner": "globex", "amount": 75, "card": "5500-3333"},
])

db.security_add_rls_policy("invoices", "tenant_rows", column="owner", match="user")
db.security_add_column_policy("invoices", "card", masking_type="FULL", allowed_roles={"billing"})

with db.as_user("acme", roles={"user"}):
    rows = db.select("invoices")
assert sorted(r["id"] for r in rows) == [1, 2]
assert all(r["card"] == "***" for r in rows)

with db.as_user("acme", roles={"billing"}):
    rows = db.select("invoices")
assert sorted(r["card"] for r in rows) == ["4111-1111", "4111-2222"]

with db.as_user("globex", roles={"user"}):
    deleted = db.execute_sql("DELETE FROM invoices")
assert deleted == 1

assert sorted(r["id"] for r in db.select("invoices")) == [1, 2]
db.close()
```

</details>

---

## Lab 9: A recommendation engine with vectors

**Goal:** recommend films similar to one a user liked, using a vector index that follows a table.

Each film has a hand-made vector of three numbers: (action, comedy, romance).

**Tasks**

1. Create an engine with a vector index of dimension 3 and constraints enabled.
2. Create `films` (`id` int, `title` str, `genre` str, `vec` list) with a unique `id`, and insert:
   - 1, `Fast Cars`, `action`, `[1.0, 0.1, 0.0]`
   - 2, `Laugh Out Loud`, `comedy`, `[0.0, 1.0, 0.2]`
   - 3, `Spy Jokes`, `comedy`, `[0.7, 0.7, 0.0]`
   - 4, `Paris Love`, `romance`, `[0.0, 0.2, 1.0]`
3. Make the vector index follow the `vec` column, keyed by `id`.
4. Write `recommend(film_id, k)`. It must read the film's vector, search for the nearest films, leave out the film itself, and return a list of titles.
5. Recommend one film for someone who liked `Fast Cars`, and one for someone who liked `Paris Love`.
6. Insert a fifth film `Explosion City`, `action`, `[1.0, 0.0, 0.0]`. Without re-indexing, show that it is now the top recommendation for `Fast Cars`.
7. Use `vector_cluster` to split the five film vectors into 2 groups. Which films share a group with `Fast Cars`?

**Check yourself**

```text
Task 5: ['Spy Jokes'] for Fast Cars; ['Laugh Out Loud'] for Paris Love
Task 6: ['Explosion City']
Task 7: Fast Cars, Spy Jokes and Explosion City are in one group
```

<details markdown="1">
<summary>Hint</summary>

`vector_index_table("films", "vec", "id")`. Each hit's `metadata["key"]` is the film id. Ask for `k + 1` results, because the film itself is always its own nearest neighbour.

</details>

<details markdown="1">
<summary>Solution</summary>

```python
from engine.database_engine import DatabaseEngine

db = DatabaseEngine(enable_vector_index=True, vector_dimension=3, enable_constraints=True)
db.create_table("films", {"id": int, "title": str, "genre": str, "vec": list})
db.constraint_add_unique("films", ["id"])
db.insert_batch("films", [
    {"id": 1, "title": "Fast Cars", "genre": "action", "vec": [1.0, 0.1, 0.0]},
    {"id": 2, "title": "Laugh Out Loud", "genre": "comedy", "vec": [0.0, 1.0, 0.2]},
    {"id": 3, "title": "Spy Jokes", "genre": "comedy", "vec": [0.7, 0.7, 0.0]},
    {"id": 4, "title": "Paris Love", "genre": "romance", "vec": [0.0, 0.2, 1.0]},
])

assert db.vector_index_table("films", "vec", "id") == 4

def recommend(film_id, k=1):
    film = db.select("films", {"id": film_id})[0]
    hits = db.vector_search(film["vec"], k=k + 1)
    ids = [h["metadata"]["key"] for h in hits if h["metadata"]["key"] != film_id][:k]
    return [db.select("films", {"id": i})[0]["title"] for i in ids]

assert recommend(1) == ["Spy Jokes"]
assert recommend(4) == ["Laugh Out Loud"]

db.insert("films", {"id": 5, "title": "Explosion City", "genre": "action", "vec": [1.0, 0.0, 0.0]})
assert recommend(1) == ["Explosion City"]

films = sorted(db.select("films"), key=lambda f: f["id"])
labels = db.vector_cluster([f["vec"] for f in films], k=2)["labels"]
same_group = [f["title"] for f, label in zip(films, labels) if label == labels[0]]
print(same_group)
assert same_group == ["Fast Cars", "Spy Jokes", "Explosion City"]
db.close()
```

</details>

**Think about it:** `Spy Jokes` is tagged `comedy`, yet it is the best match for an action film, because its vector is half action. Vectors capture "how much", which a single genre label cannot.

---

## Lab 10: Monitor a server with time-series

**Goal:** store CPU readings, summarise them, and find the busy host.

**Tasks**

1. Create an engine with time-series enabled.
2. Take `now = time.time()`. Write 60 readings for the metric `cpu`, one per minute going back in time, for host `web1`. Reading `i` (0 is the newest) has the value `30 + i % 10`.
3. Write 60 readings in the same way for host `web2` with the value `80 + i % 10`. Use one `ts_write_batch` call per host.
4. Compute the average, minimum and maximum of all readings over the last two hours.
5. Compute the number of readings for `web2` only in the last 30 minutes, using a tag filter.
6. Decide which host is busier by comparing the average of each host's readings.
7. Downsample `cpu` to 5-minute averages.

**Check yourself**

```text
Task 4: avg 59.5, min 30.0, max 89.0
Task 5: 30 readings
Task 6: web2
Task 7: ts_downsample returns a number greater than 0
```

<details markdown="1">
<summary>Hint</summary>

A batch is a list of `(timestamp, value, tags)` tuples. `ts_read_range(metric, start, end, tags_filter={"host": "web2"})` returns such tuples; the value is at index 1. Use `now - 30 * 60 + 1` as the start so that exactly 30 readings fall in the range.

</details>

<details markdown="1">
<summary>Solution</summary>

```python
import time
from engine.database_engine import DatabaseEngine

db = DatabaseEngine(enable_time_series=True)
now = time.time()

db.ts_write_batch("cpu", [(now - i * 60, float(30 + i % 10), {"host": "web1"}) for i in range(60)])
db.ts_write_batch("cpu", [(now - i * 60, float(80 + i % 10), {"host": "web2"}) for i in range(60)])

start, end = now - 2 * 3600, now + 1
assert db.ts_aggregate("cpu", start, end, aggregation="avg") == 59.5
assert db.ts_aggregate("cpu", start, end, aggregation="min") == 30.0
assert db.ts_aggregate("cpu", start, end, aggregation="max") == 89.0

recent = db.ts_read_range("cpu", now - 30 * 60 + 1, end, tags_filter={"host": "web2"})
assert len(recent) == 30

def host_average(host):
    points = db.ts_read_range("cpu", start, end, tags_filter={"host": host})
    return sum(p[1] for p in points) / len(points)

busiest = max(["web1", "web2"], key=host_average)
assert busiest == "web2"

assert db.ts_downsample("cpu", "5m", "avg") > 0
db.close()
```

</details>

---

## More ideas to practise

- **Durability:** repeat Lab 1 with `storage_type='file'`. Close the engine, open it again, and check that the books are still there. Look at the files in the data directory.
- **Shell:** do Lab 2 again using only `python3 db_cli.py shell`.
- **HTTP:** start `python3 main.py serve` and do Lab 1 with `curl`.
- **Import:** export a table to CSV, edit the file, import it into a second table.
- **Metrics:** write 1000 time-series points and compare `ts_aggregate` results for `avg`, `min` and `max`.
- **Read the source:** pick one method you used, such as `insert`, and follow it through [engine/database_engine.py](https://github.com/SaraswatiSystems/universal-database/blob/main/engine/database_engine.py) into the storage service.
