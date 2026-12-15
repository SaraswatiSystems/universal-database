# Search and Indexes

[Home](index.md) · Previous: [Specialised Engines](Specialised-Engines.md) · Next: [Constraints, Triggers and Procedures](Constraints-Triggers-Procedures.md)

All examples on this page run in order in one Python session.

## Hash and B-tree indexes

| Type | Good for | Create |
|---|---|---|
| Hash (default) | Exact match: `name = 'Bob'` | `db.create_index(t, name, [col])` |
| B-tree | Exact match and ordered data | `db.create_index(t, name, [col], index_type='btree')` |

In SQL: `CREATE INDEX idx ON t (col)` and `CREATE UNIQUE INDEX idx ON t (col)`.

## Full-text search through the engine

Index the text columns of a table. The index then follows every committed insert, update and delete.

```python
from engine.database_engine import DatabaseEngine

db = DatabaseEngine(enable_fts=True, enable_constraints=True)
db.execute_sql("CREATE TABLE articles (id INT PRIMARY KEY, title TEXT, body TEXT)")
db.execute_sql("""
    INSERT INTO articles (id, title, body) VALUES
    (1, 'Intro', 'Python is a great language'),
    (2, 'ML', 'Machine learning with Python')
""")

print(db.fts_index_table("articles", ["title", "body"], "id"))   # 2 rows indexed

for hit in db.fts_search("machine AND python"):
    print(hit["table"], hit["key"])        # articles 2

db.insert("articles", {"id": 3, "title": "DB", "body": "Python databases"})
print([h["key"] for h in db.fts_search("databases")])   # [3]
print(db.fts_suggest("pyth"))                           # ['python']
```

Each hit has `doc_id`, `score`, and for table-fed documents `table` and `key`. A malformed query raises `ValueError`.

## Full-text search on its own

You can use the index class directly, without an engine.

```python
from services.data_plane.optional.fts import FTSIndex

index = FTSIndex()
index.add_document("doc1", "Python is a great programming language")
index.add_document("doc2", "Machine learning with Python and TensorFlow")

for result in index.search("python AND machine"):
    print(result.doc_id, result.highlights)
print(index.suggest("pytho"))   # ['python']
```

## Advanced indexes: GIN, BRIN, GiST

| Kind | Indexes | Search operations |
|---|---|---|
| `gin` | Lists (tags) or scalars | `contains_all`, `contains_any`, `exact` |
| `brin` | Ordered values (dates, counters) | `=`, `<`, `<=`, `>`, `>=`, `between` |
| `gist` | Numbers or points | `range`, `overlaps`, `contains`, `nearest` |

GIN and GiST need `key_column`, a UNIQUE column that identifies the row.

```python
db.create_table("posts", {"id": int, "tags": list, "day": int})
db.constraint_add_unique("posts", ["id"])
db.insert_batch("posts", [
    {"id": 1, "tags": ["db", "python"], "day": 1},
    {"id": 2, "tags": ["python"], "day": 5},
    {"id": 3, "tags": ["go"], "day": 9},
])

db.create_advanced_index("posts", "tags", "gin", key_column="id")
print(db.advanced_index_search("posts_tags_gin", "contains_all", ["python", "db"]))
# [{'id': 1, 'tags': ['db', 'python'], 'day': 1}]

db.create_advanced_index("posts", "day", "brin")
print([r["id"] for r in db.advanced_index_search("posts_day_brin", "between", (2, 9))])
# [2, 3]

print(db.list_advanced_indexes())
db.close()
```

The default index name is `{table}_{column}_{kind}`.

## Vector indexes

Similarity search over embeddings is covered in [Specialised Engines](Specialised-Engines.md#vectors-similarity-search).

Practise: [Lab 7](Practice-Labs.md#lab-7-a-tiny-search-engine).
