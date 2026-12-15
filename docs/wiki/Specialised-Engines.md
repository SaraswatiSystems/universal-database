# Specialised Engines

[Home](index.md) · Previous: [Storage and Durability](Storage-and-Durability.md) · Next: [Search and Indexes](Search-and-Indexes.md)

Beside row tables, the database has engines for vectors, time-series, column analytics, blobs and media. Each one is off until you pass its flag. All examples on this page run in order in one Python session.

| Job | Engine | Flag |
|---|---|---|
| "Find items similar to this one" | [Vectors](#vectors-similarity-search) | `enable_vector_index` |
| CPU, temperature, prices: values with timestamps | [Time-series](#time-series-metrics-over-time) | `enable_time_series` |
| Reports that sum or average a few columns over many rows | [Column store](#column-store-analytics) | `enable_column_store` |
| Images, PDFs, large files | [Blobs](#blobs-large-binary-objects) and [media](#media-files-with-a-content-type) | `enable_blob`, `enable_media_api` |
| Orders, users, anything with updates and transactions | Row tables | always on |

```python
import time
from engine.database_engine import DatabaseEngine

db = DatabaseEngine(
    enable_vector_index=True, vector_dimension=3,
    enable_time_series=True,
    enable_column_store=True,
    enable_blob=True, enable_media_api=True,
    enable_constraints=True,
)
```

## Vectors: similarity search

### The idea

A vector (or embedding) is a list of numbers that describes an item. Items with similar meaning have vectors that point in similar directions. A vector index answers one question: which stored vectors are nearest to this query vector?

In a real application an embedding model produces the vectors, often with hundreds of numbers. To learn, small hand-made vectors work the same way. Here the three numbers mean (programming, cooking, travel).

### Add and search

```python
db.vector_add("doc1", [1.0, 0.0, 0.0], {"title": "Python Guide", "lang": "en"})
db.vector_add("doc2", [0.0, 1.0, 0.0], {"title": "Pasta Recipes", "lang": "en"})
db.vector_add("doc3", [0.9, 0.1, 0.0], {"title": "Python Tips", "lang": "de"})

for hit in db.vector_search([1.0, 0.0, 0.0], k=2):
    print(hit["vector_id"], round(hit["score"], 3), hit["metadata"]["title"])
# doc1 1.0 Python Guide
# doc3 0.994 Python Tips
```

Each hit is a dict:

| Key | Meaning |
|---|---|
| `vector_id` | The id you gave in `vector_add` |
| `distance` | How far the vector is from the query; smaller is nearer |
| `score` | A similarity value; larger is nearer |
| `metadata` | The dict you stored with the vector |

`k` is the number of results you want. Adding a vector with an id that already exists replaces it.

### Filter by metadata

`filters` keeps only vectors whose metadata matches.

```python
hits = db.vector_search([1.0, 0.0, 0.0], k=2, filters={"lang": "en"})
print([h["vector_id"] for h in hits])   # ['doc1', 'doc2']
```

### Read, delete, statistics

```python
print(db.vector_get("doc1")["vector"])     # [1.0, 0.0, 0.0]
print(db.vector_delete("doc2"))            # True
print(db.vector_get("doc2"))               # None
print(db.vector_stats()["total_vectors"])  # 2
```

### The dimension is fixed

Every vector must have exactly `vector_dimension` numbers. The default is 128.

```python
try:
    db.vector_add("bad", [1.0, 2.0])
except ValueError as exc:
    print(exc)   # vector dimension 2 != index dimension 3
```

### Keep vectors in step with a table

Store the vector in a table column, and let the index follow the table. The table needs a UNIQUE key column. The vector id becomes `table:key`.

```python
db.create_table("products", {"id": int, "name": str, "embedding": list})
db.constraint_add_unique("products", ["id"])
db.insert("products", {"id": 1, "name": "Travel bag", "embedding": [0.0, 0.0, 1.0]})

print(db.vector_index_table("products", "embedding", "id"))   # 1 row indexed

# A later insert is indexed automatically
db.insert("products", {"id": 2, "name": "Camping stove", "embedding": [0.0, 0.3, 1.0]})

for hit in db.vector_search([0.0, 0.0, 1.0], k=2):
    print(hit["vector_id"], hit["metadata"])
# products:1 {'table': 'products', 'key': 1}
# products:2 {'table': 'products', 'key': 2}
```

Use the `key` in the metadata to fetch the full row with `db.select("products", {"id": key})`.

### Metric and index type

Choose these when you create the engine.

| Option | Values | Notes |
|---|---|---|
| `vector_metric` | `'cosine'` (default), `'euclidean'`, `'dot_product'` | Cosine compares direction only. Euclidean compares straight-line distance. |
| `vector_index_type` | `'brute_force'` (default), `'hnsw'` | Brute force compares with every vector: exact, and fine for thousands of vectors. HNSW builds a graph: approximate, and much faster for large sets. |
| `hnsw_m`, `hnsw_ef_construction`, `hnsw_ef_search` | defaults 16, 200, 50 | HNSW tuning. Higher values give better recall and cost more time and memory. |

```python
fast = DatabaseEngine(enable_vector_index=True, vector_dimension=3,
                      vector_metric="euclidean", vector_index_type="hnsw")
fast.vector_add("a", [1.0, 0.0, 0.0])
fast.vector_add("b", [0.9, 0.1, 0.0])
print(fast.vector_stats()["index_type"], fast.vector_stats()["metric"])   # HNSW euclidean
print(round(fast.vector_search([1.0, 0.0, 0.0], k=2)[1]["distance"], 3))  # 0.141
fast.close()
```

On the command line the same options are `--vector-dimension`, `--vector-metric` and `--vector-index-type`.

### Helpers: distances and clustering

These work on plain lists and do not use the index.

```python
print(db.vector_batch_distance([1, 0], [[1, 0], [0, 1]], metric="cosine"))   # [0.0, 1.0]

groups = db.vector_cluster([[0, 0], [0, 1], [10, 10], [10, 11]], k=2)   # K-Means
print(sorted(groups["stats"]["cluster_sizes"]))   # [2, 2]
```

`vector_batch_distance` accepts `cosine`, `euclidean`, `dot_product` and `manhattan`.

### Vector method summary

| Method | Purpose |
|---|---|
| `vector_add(id, vector, metadata=None)` | Add or replace a vector |
| `vector_search(query, k=10, filters=None)` | Nearest neighbours |
| `vector_get(id)`, `vector_delete(id)` | Read or remove one vector |
| `vector_stats()` | Counts, dimension, metric, index type |
| `vector_index_table(table, vector_column, key_column)` | Follow a table column |
| `vector_batch_distance(query, vectors, metric)` | Distances without the index |
| `vector_cluster(vectors, k)` | K-Means clustering |

Practise: [Lab 9](Practice-Labs.md#lab-9-a-recommendation-engine-with-vectors).

## Time-series: metrics over time

A time-series point is a metric name, a timestamp (seconds since 1970), a value and optional tags.

```python
now = time.time()

db.ts_write_point("cpu.usage", now, 45.2, {"host": "server1"})

# Ten temperature readings, one per minute, from two rooms
db.ts_write_batch("temp", [
    (now - i * 60, 20.0 + i, {"room": "a" if i % 2 else "b"})
    for i in range(10)
])
print(db.ts_list_metrics())   # ['cpu.usage', 'temp']
```

### Read

```python
points = db.ts_read_range("temp", now - 300, now + 1)        # the last five minutes
print(len(points))                                           # 6
print(points[0])                                             # (timestamp, value, tags)

room_a = db.ts_read_range("temp", now - 3600, now + 1, tags_filter={"room": "a"})
print(len(room_a))                                           # 5

print(db.ts_read_latest("temp", 1)[0][1])                    # 20.0, the newest value
```

### Aggregate

```python
for func in ("min", "max", "avg", "sum", "count"):
    print(func, db.ts_aggregate("temp", now - 3600, now + 1, aggregation=func))
# min 20.0, max 29.0, avg 24.5, sum 245.0, count 10
```

### Downsample and retention

Downsampling stores a coarser copy, for example one average per five minutes, so that long ranges stay cheap to read. Retention deletes points older than the retention period (7 days by default).

```python
print(db.ts_downsample("temp", "5m", "avg") > 0)   # True: number of downsampled points
print(db.ts_apply_retention())                     # 0: nothing is old enough to delete
print(db.ts_stats()["total_points"])               # 11
```

### Time-series method summary

| Method | Purpose |
|---|---|
| `ts_write_point(metric, timestamp, value, tags=None)` | Write one point |
| `ts_write_batch(metric, [(timestamp, value, tags), ...])` | Write many points |
| `ts_read_range(metric, start, end, tags_filter=None)` | Points in a time range |
| `ts_read_latest(metric, n)` | Newest `n` points |
| `ts_aggregate(metric, start, end, aggregation='avg')` | `avg`, `sum`, `min`, `max`, `count` |
| `ts_downsample(metric, resolution, aggregation='avg')` | Store a coarser copy |
| `ts_apply_retention()` | Delete old points |
| `ts_list_metrics()`, `ts_stats()` | What is stored |

Practise: [Lab 10](Practice-Labs.md#lab-10-monitor-a-server-with-time-series).

## Column store: analytics

A row table keeps each row together. A column store keeps each column together. A sum over one column then reads only that column, which is much faster on wide tables.

```python
db.cs_create_table("sales", {"product": str, "revenue": float, "qty": int, "region": str})
db.cs_insert("sales", {"product": "laptop", "revenue": 10.0, "qty": 1, "region": "north"})
db.cs_insert_batch("sales", [
    {"product": "phone",  "revenue": 5.0, "qty": 4, "region": "south"},
    {"product": "tablet", "revenue": 7.0, "qty": 2, "region": "north"},
])

print(db.cs_aggregate("sales", "revenue", "sum"))                     # 22.0
print(db.cs_aggregate("sales", "revenue", "sum", group_by="region"))  # {'north': 17.0, 'south': 5.0}
print(db.cs_scan("sales", ["product"]))                               # read one column only
```

### Filter while aggregating

`cs_pushdown_aggregate` applies a condition on one column while it aggregates another, without building rows.

```python
# Total revenue of sales with qty > 1
print(db.cs_pushdown_aggregate("sales", "revenue", "sum",
                               predicate_column="qty", predicate_op=">", predicate_value=1))   # 12.0
```

### Column statistics

```python
stats = db.cs_get_column_stats("sales", "revenue")
print(stats["min"], stats["max"], stats["count"])   # 5.0 10.0 3
print(db.cs_list_tables())                          # ['sales']
```

You can also put a SQL table on the column engine with `CREATE TABLE t (...) USING column` and query it with normal SQL.

## Blobs: large binary objects

```python
data = b"x" * 100_000
info = db.blob_put("big-file", data)
print(info["size"], info["chunks"], info["deduplicated"])   # 100000 2 False

print(len(db.blob_get("big-file")))                         # 100000
print(sum(len(chunk) for chunk in db.blob_iter("big-file")))  # 100000, read chunk by chunk
```

- A blob is split into chunks. Each chunk is stored under the hash of its content.
- The same content stored twice uses the space once:

```python
print(db.blob_put("copy", data)["deduplicated"])   # True
print(db.blob_verify("big-file")["valid"])         # True: every chunk matches its hash
print(db.blob_list())                              # ['big-file', 'copy']
db.blob_delete("copy")
```

`blob_put` accepts bytes, a file object or a path. `blob_stat(id)` returns size, hash and metadata. `blob_gc()` reports unreferenced chunks, and deletes them only with `confirm=True`. On file storage blobs live in `<data_dir>/_blobs/`.

## Media: files with a content type

The media API sits on top of the blob store and adds a content type and metadata.

```python
db.media_upload("logo", b"\x89PNG pretend image", "image/png", {"alt": "Company logo"})

got = db.media_download("logo")
print(got["metadata"]["content_type"], got["data"][:4])        # image/png b'\x89PNG'
print([m["file_id"] for m in db.media_list("image/png")])      # ['logo']
db.media_delete("logo")
```

## Clean up

```python
db.close()
```

Next: [Search and Indexes](Search-and-Indexes.md). More small features, such as JSON queries, the cache and streams, are in [More Features](More-Features.md).
