# Operations

[Home](index.md) · Previous: [HTTP Gateway and Web UI](HTTP-Gateway-and-Web-UI.md) · Next: [More Features](More-Features.md)

All Python examples on this page run in order in one session.

## Backup and restore

Backups need `enable_admin=True`. A backup is a signed JSON file in `<data_dir>/_backups/`.

```python
from engine.database_engine import DatabaseEngine

db = DatabaseEngine(storage_type='file', data_dir='./wiki_ops_db', enable_admin=True)
if "items" in db.list_tables():
    db.drop_table("items")
db.create_table("items", {"id": int})
db.insert("items", {"id": 1})

backup = db.backup_create()
print(backup["backup_id"], backup["status"], backup["tables"])

db.insert("items", {"id": 2})                 # a change after the backup

print(db.backup_verify(backup["backup_id"]))   # True: the signature is valid
db.backup_restore(backup["backup_id"])         # replaces the rows of each restored table
print(db.select("items"))                      # [{'id': 1}]
```

| Method | Purpose |
|---|---|
| `backup_create(tables=None)` | Full backup of all or some tables |
| `backup_create_incremental(base_backup_id)` | Only the changes since a base backup |
| `backup_list()` | List backups |
| `backup_verify(backup_id)` | Check the HMAC signature |
| `backup_restore(backup_id, tables=None, force=False)` | Restore a full backup |
| `backup_restore_incremental(backup_id)` | Restore an incremental chain |
| `backup_delete(backup_id)`, `backup_cleanup(...)` | Remove old backups |

From the command line: `python3 tools/backup_cli.py --data-dir ./wiki_ops_db --storage-type file list`.

Keep the backup key file (`*backup_hmac.key`) safe and out of version control. Without it, backups cannot be verified.

## Change data capture

Change data capture (CDC) gives you a stream of row changes, for example to feed a cache or another system.

```python
db.close()
db = DatabaseEngine(enable_cdc=True)
db.create_table("items", {"id": int})

db.enable_cdc("items")
db.cdc_subscribe("my_reader", ["items"])

db.insert("items", {"id": 1})
db.update("items", {"id": 1}, {"id": 2})

events = db.cdc_poll("my_reader")
for e in events:
    print(e["lsn"], e["op"], e["old"], e["new"])
# 1 insert None {'id': 1}
# 2 update {'id': 1} {'id': 2}

db.cdc_ack("my_reader", events[-1]["lsn"])   # confirm; unconfirmed events are delivered again
print(db.cdc_poll("my_reader"))              # []
```

Delivery is at-least-once: your reader must cope with seeing an event twice.

## Maintenance

```python
print(db.execute_sql("VACUUM items"))   # reclaim space left by deleted rows
print(db.get_stats())                   # tables, active transactions, health flags
db.close()
```

`ANALYZE <table>` refreshes the optimizer's statistics; it needs `enable_optimizer=True`. On file storage, `db.checkpoint()` syncs the data files and truncates the write-ahead log, and `db.compact_table(name)` compacts a table. `--enable-compaction` and `--enable-background-tasks` run these in the background.

## Monitoring

| Need | Enable | Call |
|---|---|---|
| Overall health | `enable_admin` | `health_status()` |
| Your own metrics | `enable_observability` | `record_metric(name, value)`, `get_metrics()` |
| Traces | `enable_observability` | `start_trace`, `end_trace`, `get_traces` |
| Slow queries | `enable_analytics` | `analytics_slow_queries(limit)` |
| Alerts | `enable_admin` | `alert_add_rule(name, metric, condition, threshold)`, `alert_active()` |
| Time one query | always | `profile_query(sql)` |
| Query plan with costs | `enable_optimizer` | `explain_query(sql)` |

The Web UI shows the same data on its Observe pages.

## Server operations

- `python3 main.py status` reports whether a server is running. The PID file is `<data_dir>/database.pid`.
- Sending SIGHUP to the server reloads `read_only` and `log_level` from the environment and the config file.
- `--read-only` starts a server that refuses writes.
- On shutdown the gateway rolls back all open transactions.

## Replication, sharding and high availability

These exist (`enable_replication`, `enable_sharding`, `enable_ha`, `enable_mpp`) but are single-process or experimental in 1.0.0. High availability is membership and health data only: there is no automatic failover. Use them to learn the ideas, not to protect real data.

## Upgrading

Opening a data directory written by a pre-1.0 build needs no manual step. Two limits are listed in the [CHANGELOG](https://github.com/SaraswatiSystems/universal-database/blob/main/CHANGELOG.md): LSM secondary indexes must be recreated, and old WAL lines are kept but not replayed.

Next: [More Features](More-Features.md).
