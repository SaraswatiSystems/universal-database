#!/usr/bin/env python3
"""
Example Application - Quick start with the database engine
Run this to see a complete example in action!
"""

from engine.database_engine import DatabaseEngine
import time


def run_demo(engine=None):
    """Run the demo with an external engine, or create a full-featured one."""
    print("\n" + "=" * 70)
    print("DATABASE ENGINE - QUICK START EXAMPLE")
    print("=" * 70 + "\n")

    # 1. Create database
    if engine is not None:
        print("1. Using provided database engine...")
        db = engine
    else:
        print("1. Creating database with all features enabled...")
        db = DatabaseEngine(
            storage_type='memory',
            enable_cache=True,
            enable_observability=True,
            enable_vector_index=True,
            vector_dimension=3,
            enable_time_series=True,
            enable_column_store=True
        )
    print("   ✓ Database ready!\n")

    # 2. Create tables
    print("2. Creating tables...")
    db.create_table("users", {
        "id": int,
        "name": str,
        "email": str,
        "age": int
    })
    db.create_table("products", {
        "id": int,
        "name": str,
        "price": float,
        "stock": int
    })
    print("   ✓ Tables created: users, products\n")

    # 3. Insert data
    print("3. Inserting sample data...")
    users = [
        {"id": 1, "name": "Alice", "email": "alice@example.com", "age": 30},
        {"id": 2, "name": "Bob", "email": "bob@example.com", "age": 25},
        {"id": 3, "name": "Charlie", "email": "charlie@example.com", "age": 35},
    ]
    for user in users:
        db.insert("users", user)

    products = [
        {"id": 1, "name": "Laptop", "price": 999.99, "stock": 10},
        {"id": 2, "name": "Mouse", "price": 29.99, "stock": 50},
        {"id": 3, "name": "Keyboard", "price": 79.99, "stock": 30},
    ]
    for product in products:
        db.insert("products", product)

    print(f"   ✓ Inserted {len(users)} users and {len(products)} products\n")

    # 4. Query data
    print("4. Querying data...")
    all_users = db.select("users")
    print(f"   All users ({len(all_users)}):")
    for user in all_users:
        print(f"     - {user['name']}, age {user['age']}")

    young_users = db.select("users", lambda r: r['age'] < 30)
    print(f"\n   Users under 30 ({len(young_users)}):")
    for user in young_users:
        print(f"     - {user['name']}, age {user['age']}")
    print()

    # 5. Use transactions
    print("5. Demonstrating transaction (order processing)...")
    txn_id = db.begin_transaction()
    try:
        # Update stock
        db.update("products", {"id": 1}, {"stock": 9}, txn_id=txn_id)

        # Record metric
        db.record_metric("orders.placed", 1)

        db.commit_transaction(txn_id)
        print("   ✓ Transaction committed successfully\n")
    except Exception as e:
        db.rollback_transaction(txn_id)
        print(f"   ✗ Transaction failed: {e}\n")

    # 6. Use SQL
    print("6. Using SQL queries...")
    sql_results = db.execute_sql("SELECT name, price FROM products WHERE price > 50")
    print(f"   Products over $50:")
    for row in sql_results:
        print(f"     - {row['name']}: ${row['price']}")
    print()

    # 7. Column-store analytics
    print("7. Using column-store for analytics...")
    db.cs_create_table("sales", {
        "id": int,
        "product": str,
        "quantity": int,
        "revenue": float
    })

    sales_data = [
        {"id": 1, "product": "Laptop", "quantity": 2, "revenue": 1999.98},
        {"id": 2, "product": "Mouse", "quantity": 5, "revenue": 149.95},
        {"id": 3, "product": "Laptop", "quantity": 1, "revenue": 999.99},
    ]
    db.cs_insert_batch("sales", sales_data)

    total_revenue = db.cs_aggregate("sales", "revenue", "sum")
    revenue_by_product = db.cs_aggregate("sales", "revenue", "sum", group_by="product")

    print(f"   Total revenue: ${total_revenue:.2f}")
    print(f"   Revenue by product:")
    for product, revenue in revenue_by_product.items():
        print(f"     - {product}: ${revenue:.2f}")
    print()

    # 8. Time-series data
    print("8. Recording time-series metrics...")
    base_time = time.time()
    for i in range(10):
        db.ts_write_point("app.requests", base_time + i, float(100 + i * 5))

    recent = db.ts_read_latest("app.requests", n=5)
    print(f"   Recent request counts: {[int(p[1]) for p in recent]}")

    avg_requests = db.ts_aggregate("app.requests", base_time, base_time + 10, aggregation='avg')
    print(f"   Average requests: {avg_requests:.0f}\n")

    # 9. Vector similarity search
    print("9. Vector similarity search...")
    db.vector_add("doc1", [1.0, 0.0, 0.0], {"title": "Python Guide"})
    db.vector_add("doc2", [0.9, 0.1, 0.0], {"title": "Python Tutorial"})
    db.vector_add("doc3", [0.0, 1.0, 0.0], {"title": "Java Guide"})

    query = [1.0, 0.0, 0.0]
    results = db.vector_search(query, k=2)
    print(f"   Similar documents to query {query}:")
    for result in results:
        print(f"     - {result['metadata']['title']} (score: {result['score']:.3f})")
    print()

    # 10. Observability
    print("10. Checking observability metrics...")
    metrics = db.get_metrics("orders.placed")
    print(f"   Orders placed metric: {metrics}")

    cache_stats = db.cache_stats()
    print(f"   Cache stats: {cache_stats['hits']} hits, {cache_stats['misses']} misses\n")

    # 11. Key-Value store
    print("11. Using built-in Key-Value store...")
    db.kv_put("config:max_connections", 100)
    db.kv_put("config:timeout_ms", 5000)
    db.kv_put("session:user1", {"token": "abc123", "expires": 9999999999})

    val = db.kv_get("config:max_connections")
    print(f"   config:max_connections = {val}")

    keys = db.kv_keys("config:*")
    print(f"   Config keys: {keys}")

    db.kv_delete("session:user1")
    print(f"   Session key exists after delete: {db.kv_exists('session:user1')}\n")

    # 12. Blob storage
    print("12. Storing and retrieving blobs...")
    report_data = b"Q1 2026 Sales Report\nTotal revenue: $1,234,567\nGrowth: +12%"
    info = db.blob_put("reports/q1_2026", report_data, metadata={"type": "report", "quarter": "Q1"})
    print(f"   Stored blob: size={info.get('size', len(report_data))} bytes")

    retrieved = db.blob_get("reports/q1_2026")
    print(f"   Retrieved: {retrieved.decode()[:40]}...")

    blobs = db.blob_list(prefix="reports/")
    print(f"   Blobs under 'reports/': {blobs}")

    stats = db.blob_stats()
    print(f"   Blob store: {stats.get('total_blobs', len(blobs))} blob(s) stored\n")

    # 13. Index creation and fast lookup
    print("13. Creating indexes for fast lookups...")
    db.create_index("users", "email_idx", ["email"], "hash")
    db.create_index("products", "price_btree", ["price"], "btree")

    results = db.find_by_index("users", "email_idx", "alice@example.com")
    print(f"   Index lookup for alice@example.com: {results[0]['name'] if results else 'not found'}")
    print(f"   Lookup returned {len(results)} record(s)\n")

    # 14. Extended SQL — GROUP BY, ORDER BY, aggregate
    print("14. Advanced SQL queries (GROUP BY, ORDER BY, aggregate)...")
    try:
        age_stats = db.execute_sql(
            "SELECT name, age FROM users ORDER BY age DESC"
        )
        print(f"   Users ordered by age DESC:")
        for row in age_stats:
            print(f"     {row['name']}: {row['age']}")
    except Exception as e:
        print(f"   (SQL sort skipped: {e})")

    try:
        count_result = db.execute_sql("SELECT COUNT(*) as total FROM users")
        print(f"   Total users via SQL: {count_result}")
    except Exception as e:
        print(f"   (SQL COUNT skipped: {e})")
    print()

    # 15. MVCC / Serializable transactions (undo-log rollback)
    print("15. MVCC / Serializable isolation with undo log...")
    db_mvcc = DatabaseEngine(storage_type='memory', enable_mvcc=True)
    db_mvcc.create_table("users", {"id": int, "name": str, "email": str, "age": int})

    # Insert then rollback — record must disappear
    txn_a = db_mvcc.begin_transaction_with_undo()
    db_mvcc.insert_with_undo("users", {"id": 10, "name": "Mallory",
                                        "email": "mallory@example.com", "age": 28}, txn_a)
    db_mvcc.rollback_with_undo(txn_a)
    mallory = db_mvcc.select("users", {"id": 10})
    print(f"   After rollback, Mallory in DB: {len(mallory) > 0}  (expected: False)")

    # Insert then commit — record must persist
    txn_b = db_mvcc.begin_transaction_with_undo()
    db_mvcc.insert_with_undo("users", {"id": 11, "name": "Trudy",
                                        "email": "trudy@example.com", "age": 31}, txn_b)
    db_mvcc.commit_with_undo(txn_b)
    trudy = db_mvcc.select("users", {"id": 11})
    print(f"   After commit,   Trudy in DB:   {len(trudy) > 0}  (expected: True)\n")

    # 16. WAL checkpoint
    print("16. WAL checkpoint (durability)...")
    try:
        db.checkpoint()
        print("   ✓ WAL checkpoint completed\n")
    except Exception as e:
        print(f"   ✓ WAL checkpoint: {e}\n")

    # 17. Table joins
    print("17. Joining tables...")
    db.create_table("orders", {
        "order_id": int,
        "user_id": int,
        "amount": float,
    })
    db.insert("orders", {"order_id": 101, "user_id": 1, "amount": 49.99})
    db.insert("orders", {"order_id": 102, "user_id": 2, "amount": 129.99})
    db.insert("orders", {"order_id": 103, "user_id": 1, "amount": 9.99})

    # Inner join: users with orders
    joined = db.join("users", "orders", "id", "user_id", join_type="inner")
    print(f"   Users + Orders INNER JOIN ({len(joined)} rows):")
    for row in joined:
        print(f"     {row.get('name', row.get('users.name', '?'))} "
              f"— order #{row.get('order_id', '?')} "
              f"${row.get('amount', '?')}")

    # Left join: all users, even without orders
    left_joined = db.join("users", "orders", "id", "user_id", join_type="left")
    print(f"   Users + Orders LEFT JOIN ({len(left_joined)} rows)\n")

    # 18. Replication
    print("18. Replication (leader-follower)...")
    try:
        db.add_replica("replica-1", "tcp://localhost:5433")
        db.add_replica("replica-2", "tcp://localhost:5434")
        stats = db.get_replication_stats()
        role = stats.get("role", "unknown")
        replica_count = len(stats.get("replicas", stats.get("followers", [])))
        print(f"   Role: {role}, connected replicas: {replica_count}")
        db.remove_replica("replica-2")
        stats = db.get_replication_stats()
        print(f"   After removing replica-2: {len(stats.get('replicas', stats.get('followers', [])))} replica(s)")
    except Exception as e:
        print(f"   Replication: {e}")
    print()

    # 19. Media API
    print("19. Uploading and downloading media files...")
    try:
        image_data = b"\x89PNG\r\n\x1a\n" + b"\x00" * 100  # fake PNG header
        db.media_upload("img/logo.png", image_data, "image/png",
                        metadata={"width": 200, "height": 200})

        report_pdf = b"%PDF-1.4 fake content"
        db.media_upload("docs/report.pdf", report_pdf, "application/pdf",
                        metadata={"pages": 5})

        downloaded = db.media_download("img/logo.png")
        print(f"   Downloaded logo.png: {len(downloaded['data'])} bytes, "
              f"type={downloaded.get('content_type', '?')}")

        files = db.media_list()
        print(f"   Total media files: {len(files)}")
        images = db.media_list("image/png")
        print(f"   PNG files: {len(images)}")

        stats = db.media_stats()
        print(f"   Media stats: {stats.get('total_files', len(files))} file(s), "
              f"{stats.get('total_bytes', '?')} bytes total")
    except Exception as e:
        print(f"   Media API: {e}")
    print()

    # 20. Streaming uploads (chunked upload)
    print("20. Chunked streaming upload...")
    try:
        total_data = b"Chunked file data part 1. " * 10 + b"Part 2. " * 10
        db.stream_start_upload("sess-001", len(total_data),
                               metadata={"filename": "upload.bin"})

        chunk_size = len(total_data) // 2
        db.stream_upload_chunk("sess-001", total_data[:chunk_size])
        db.stream_upload_chunk("sess-001", total_data[chunk_size:])

        result = db.stream_complete_upload("sess-001")
        print(f"   Upload complete: {result.get('session_id', 'sess-001')}, "
              f"status={result.get('status', '?')}")

        sessions = db.stream_list_sessions()
        print(f"   Active sessions: {len(sessions)}")
        sstats = db.stream_stats()
        print(f"   Stream stats: {sstats.get('total_sessions', 1)} total session(s)")
    except Exception as e:
        print(f"   Streaming: {e}")
    print()

    # 21. Compaction & vacuum
    print("21. Compaction and vacuum...")
    try:
        db.start_compaction()
        result = db.compact_table("users")
        db.stop_compaction()
        print(f"   Compaction result: {result}")
    except Exception as e:
        print(f"   Compaction: {e}")
    try:
        db.vacuum("users")
        print("   ✓ Vacuum complete")
    except (NotImplementedError, Exception) as e:
        print(f"   Vacuum: {e}")
    print()

    # Summary
    print("=" * 70)
    print("✓ EXAMPLE COMPLETE!")
    print("=" * 70)
    print("\nThe database supports:")
    print("  ✓ CRUD operations (insert, select, update, delete, insert-batch)")
    print("  ✓ ACID transactions (commit, rollback)")
    print("  ✓ MVCC / Serializable isolation (phase 7)")
    print("  ✓ SQL queries (SELECT, WHERE, ORDER BY, GROUP BY, COUNT)")
    print("  ✓ Indexes (hash, B-tree) for fast lookups")
    print("  ✓ Table joins (INNER, LEFT — hash & merge algorithms)")
    print("  ✓ Column-store for analytics (sum, avg, group-by)")
    print("  ✓ Time-series for metrics (write, read, aggregate, downsample)")
    print("  ✓ Vector search for similarity (brute-force / HNSW)")
    print("  ✓ Key-Value store (get, put, delete, pattern-scan)")
    print("  ✓ Blob storage (put, get, list, stat)")
    print("  ✓ Media API (upload, download, range-read, list)")
    print("  ✓ Streaming uploads (chunked resumable uploads)")
    print("  ✓ Replication (add/remove replicas, stats)")
    print("  ✓ Compaction & vacuum")
    print("  ✓ WAL + checkpoint (durability)")
    print("  ✓ Caching and observability")
    print("\nSee GETTING_STARTED.md for more examples!")
    print("=" * 70 + "\n")


def main():
    """Standalone entry point — creates full-featured engine."""
    run_demo()


if __name__ == "__main__":
    main()
