# Feature Registry for Database Engine (Microservice-ready)

import math
import os
from typing import Optional

from services.data_plane.core.catalog.local import InProcessCatalogService
from services.data_plane.core.catalog.file_backed import FileBackedCatalogService
from services.data_plane.core.data_model.local import InProcessDataModelService
from services.data_plane.core.execution.local import InProcessExecutionService
from services.data_plane.core.index.local import InProcessIndexService
from services.data_plane.core.record_codec.local import InProcessRecordCodecService
from services.data_plane.core.storage.local import InProcessStorageService
from services.data_plane.core.storage.file_backed import FileBackedStorageService
from services.data_plane.core.storage.lsm_storage import LSMStorageService
from services.data_plane.core.storage.btree_storage import BTreeStorageService
from services.data_plane.core.storage.multi_engine import MultiEngineStorageService
from services.data_plane.core.transaction.local import InProcessTransactionService
from services.data_plane.optional.query.sql_service import SQLQueryService
from services.data_plane.optional.query.json_service import JSONQueryService
from services.data_plane.optional.query.kv_service import KVService
from services.data_plane.optional.recovery.wal_recovery import WALRecoveryService
from services.data_plane.optional.recovery.undo_log import InMemoryUndoLogService
from services.data_plane.optional.recovery.compaction import BackgroundCompactionService
from services.data_plane.optional.cache.lru_cache import LRUCacheService
from services.data_plane.optional.cache.buffer_pool import LRUBufferPoolService
from services.control_plane.observability.local import InProcessObservabilityService
from services.data_plane.optional.replication.service import DataPlaneReplicationService
from services.data_plane.optional.replication.interfaces import ReplicationMode
from services.data_plane.optional.sharding.service import HashShardingService, RangeShardingService
# Phase 5 services
from services.data_plane.core.blob.blob_service import ChunkedBlobService
from services.data_plane.optional.media_api.media_service import MediaAPIService
from services.data_plane.optional.streaming.streaming_service import ResumableStreamingService
from services.data_plane.optional.vector_index.vector_service import BruteForceVectorIndex, HNSWVectorIndex
from services.data_plane.core.storage.engines.time_series_store.time_series_engine import TimeSeriesStorageEngine
from services.data_plane.core.storage.engines.column_store.column_engine import ColumnStoreEngine
# Phase 7 services
from services.data_plane.core.mvcc.version_store import InProcessVersionStore
from services.data_plane.core.mvcc.snapshot import SnapshotManager
from services.data_plane.core.mvcc.version_gc import VersionGarbageCollector
from services.data_plane.optional.concurrency.thread_pool import QueryThreadPool
from services.data_plane.optional.concurrency.parallel_executor import ParallelQueryExecutor
from services.data_plane.optional.maintenance.task_scheduler import BackgroundTaskScheduler
from services.data_plane.optional.security.column_security import ColumnSecurity
# Phase 9 services
from services.data_plane.optional.schema_evolution.online_ddl import OnlineDDLService
# Phase 10 & 14 services
from services.data_plane.core.procedures.procedure import ProcedureManager
from services.data_plane.core.procedures.trigger import TriggerManager
from services.data_plane.core.procedures.udf import FunctionManager
# Phase 11 services
from services.data_plane.optional.views.materialized_view import MaterializedViewManager
# Phase 12 services
from services.data_plane.optional.analytics.query_analytics import QueryAnalytics
from services.data_plane.optional.analytics.health_monitor import HealthMonitor
from services.data_plane.optional.analytics.alerting import AlertManager
# Phase 13 services
from services.data_plane.core.constraints.constraint_validator import ConstraintValidator
# Phase 16 services
from services.data_plane.optional.fts.fts_index import FTSIndex
# Phase 18 services
from services.data_plane.optional.ha.cluster import ClusterManager
from services.data_plane.optional.ha.raft import RaftNode, RaftLog
# Phase 19 services
from services.data_plane.optional.optimizer.optimizer import QueryOptimizer
from services.data_plane.optional.optimizer.buffer_pool import BufferPool
from services.data_plane.optional.optimizer.query_cache import QueryCache
from services.data_plane.optional.optimizer.profiler import QueryProfiler
# Phase 21 services
from services.data_plane.optional.admin.users import UserManager, RoleManager
from services.data_plane.optional.admin.access_control import AccessControl
from services.data_plane.optional.admin.backup import BackupManager
from services.data_plane.optional.admin.monitoring import MonitoringService
# Phase 23 services
from services.data_plane.optional.distributed.two_phase_commit import TwoPhaseCommitCoordinator
from services.data_plane.optional.distributed.saga import SagaOrchestrator


class FeatureRegistry:
    def __init__(self):
        self.storage = None
        self.catalog = None
        self.execution = None
        self.data_model = None
        self.record_codec = None
        self.index = None
        self.txn = None
        self.query_sql = None
        self.query_json = None
        self.query_kv = None
        self.query = None
        self.recovery = None
        self.undo_log = None
        self.compaction = None
        self.cache = None
        self.buffer_pool = None
        self.observability = None
        self.replication = None
        self.sharding = None
        self.blob = None
        self.media_api = None
        self.streaming = None
        self.vector_index = None
        self.time_series_engine = None
        self.column_store_engine = None
        self.mvcc_store = None
        self.snapshot_manager = None
        self.version_gc = None
        self.query_thread_pool = None
        self.parallel_executor = None
        self.task_scheduler = None
        # Phase 9: Schema evolution
        self.schema_evolution = None
        # Phase 10 & 14: Procedures, triggers, UDFs
        self.procedures = None
        self.triggers = None
        self.functions = None
        # Phase 11: Materialized views
        self.views = None
        # Phase 12: Analytics & monitoring
        self.analytics = None
        self.health_monitor = None
        self.alert_manager = None
        # Phase 13: Constraints
        self.constraints = None
        # Phase 16: Full-text search
        self.fts = None
        # Phase 18: High availability
        self.ha = None
        # Phase 19: Query optimizer
        self.optimizer = None
        self.query_buffer_pool = None
        self.query_cache = None
        self.profiler = None
        # Phase 21: Administration
        self.user_manager = None
        self.role_manager = None
        self.access_control = None
        self.backup_manager = None
        self.monitoring = None
        # Phase 23: Distributed
        self.two_phase_commit = None
        self.saga = None
        # Security
        self.col_security = None

    @classmethod
    def in_process(cls, config=None, **kwargs):
        """Create an in-process feature registry (delegates to create_registry)."""
        if config is None:
            config = {}
        merged = dict(kwargs)
        merged.update(config)
        return create_registry(merged)


class _ExtrasQueue(list):
    """``holder['extras']``: appending (name, provider, validator, applier,
    scope) registers the extra on the BackupManager immediately."""

    def __init__(self, mgr):
        super().__init__()
        self._mgr = mgr

    def append(self, args):
        self._mgr.register_extra(*args)
        super().append(args)


def _build_backup_manager(storage, config, data_dir):
    """Build a BackupManager reading rows/schemas from ``storage``.

    Restore goes through ``reg.backup_restore_hook`` (set by the engine facade
    so indexes, constraints and feeds stay consistent); without a hook it is
    refused rather than silently bypassing the facade.
    """
    holder = {}

    def _provider():
        return {t: [dict(r) for r in storage.read(t)] for t in storage.list_tables()}

    def _schemas():
        return {t: storage.get_schema(t) for t in storage.list_tables()}

    def _restorer(table_name, rows, txn_id=None):
        hook = holder.get('hook')
        if hook is None:
            raise RuntimeError("Backup restore requires the DatabaseEngine facade")
        return hook(table_name, rows, txn_id)

    backup_dir = config.get("backup_dir") or os.path.join(data_dir, '_backups')
    mgr = BackupManager(_provider, _restorer, _schemas, backup_dir=backup_dir,
                        regenerate_key=bool(config.get("backup_regenerate_key")),
                        **({"max_backup_bytes": config["max_backup_bytes"]} if "max_backup_bytes" in config else {}))
    mgr._restore_hook_holder = holder
    # Deferral like the restore hook: the engine facade later appends
    # (name, provider, validator, applier, scope) to holder['extras'].
    holder['extras'] = _ExtrasQueue(mgr)
    return mgr


VALID_STORAGE_TYPES = ('memory', 'file', 'lsm', 'btree', 'multi')


def _make_user_manager(config: dict) -> 'UserManager':
    """BKP2-7-F2: opt-in ``bootstrap_password_sink`` (callable taking the
    password). When set and no ``DB_ADMIN_PASSWORD`` is configured, the
    one-time bootstrap admin password goes to the sink instead of the
    stderr/log warning (still must be changed on first login). Default (no
    sink) is unchanged: the password is logged once."""
    sink = config.get('bootstrap_password_sink')
    if sink is None or os.environ.get('DB_ADMIN_PASSWORD'):
        return UserManager()
    if not callable(sink):
        raise ValueError("bootstrap_password_sink must be callable or None")
    import secrets as _secrets
    pw = _secrets.token_urlsafe(18)
    um = UserManager(admin_password=pw)
    admin = um._users.get('admin')
    if admin is not None:
        admin.must_change_password = True
    sink(pw)
    return um


def _media_read_only(config: dict, storage_type: str, data_dir: str) -> bool:
    """AUD25-MEDIA-1: open the media service read-only for a read-only engine
    or a replication follower (``security_unsynced`` marker in ``data_dir``)."""
    if config.get('read_only'):
        return True
    if storage_type != 'memory' and data_dir:
        return os.path.exists(os.path.join(data_dir, 'security_unsynced'))
    return False


def create_registry(config=None):
    """Create an in-process feature registry with all services.

    Args:
        config: Configuration dict with all settings.
    """
    import os

    if config is None:
        config = {}
    storage_type = config.get("storage_type", "memory")
    data_dir = config.get("data_dir", "./data")
    # Durability of file storage: 'fsync' (default) | 'fdatasync' | 'none'.
    # Same knob name as the admin config parameter `wal_sync_mode`.
    wal_sync_mode = config.get("wal_sync_mode", os.environ.get("DB_WAL_SYNC_MODE", "fsync"))
    enable_query = config.get("enable_query", True)
    enable_recovery = config.get("enable_recovery", True)
    enable_compaction = config.get("enable_compaction", False)
    enable_cache = config.get("enable_cache", True)
    enable_observability = config.get("enable_observability", True)
    enable_replication = config.get("enable_replication", False)
    enable_sharding = config.get("enable_sharding", False)
    sharding_strategy = config.get("sharding_strategy", "hash")
    enable_blob = config.get("enable_blob", True)
    enable_media_api = config.get("enable_media_api", True)
    enable_streaming = config.get("enable_streaming", True)
    enable_vector_index = config.get("enable_vector_index", False)
    vector_dimension = config.get("vector_dimension", 128)
    vector_metric = config.get("vector_metric", "cosine")
    vector_index_type = config.get("vector_index_type", "brute_force")
    enable_time_series = config.get("enable_time_series", False)
    enable_column_store = config.get("enable_column_store", False)
    enable_mvcc = config.get("enable_mvcc", False)
    enable_parallel_queries = config.get("enable_parallel_queries", False)
    query_workers = config.get("query_workers", 4)
    enable_background_tasks = config.get("enable_background_tasks", False)
    # Phase 9-23 feature flags
    enable_schema_evolution = config.get("enable_schema_evolution", False)
    enable_procedures = config.get("enable_procedures", False)
    enable_views = config.get("enable_views", False)
    enable_analytics = config.get("enable_analytics", False)
    enable_constraints = config.get("enable_constraints", False)
    enable_fts = config.get("enable_fts", False)
    enable_ha = config.get("enable_ha", False)
    enable_optimizer = config.get("enable_optimizer", False)
    enable_admin = config.get("enable_admin", False)
    enable_distributed = config.get("enable_distributed", False)
    enable_security = config.get("enable_security", False)

    if storage_type not in VALID_STORAGE_TYPES:
        raise ValueError(f"Unknown storage_type {storage_type!r}; valid types: "
                         f"{', '.join(VALID_STORAGE_TYPES)}")
    # Create base storage backend
    if storage_type == 'file':
        base_storage = FileBackedStorageService(
            data_dir, sync_mode=wal_sync_mode,
            wal_max_bytes=int(config.get("wal_max_bytes",
                                         os.environ.get("DB_WAL_MAX_BYTES", 64 * 1024 * 1024))))
        catalog = FileBackedCatalogService(data_dir, sync_mode=wal_sync_mode)
    elif storage_type == 'lsm':
        base_storage = LSMStorageService(data_dir=data_dir, sync_mode=wal_sync_mode)
        # LSM owns <data_dir>/catalog.json, so the persistent catalog (column
        # options such as AUTOINCREMENT, table models) lives in a subdirectory.
        catalog = FileBackedCatalogService(os.path.join(data_dir, '_catalog'),
                                           sync_mode=wal_sync_mode)
    elif storage_type == 'btree':
        if 'data_dir' in config:
            import warnings
            warnings.warn(
                "storage_type='btree' is in-memory only; data_dir is ignored and "
                "nothing is persisted. Use storage_type='file' or 'lsm' for durability.",
                RuntimeWarning, stacklevel=3)
        base_storage = BTreeStorageService()
        catalog = InProcessCatalogService()
    else:
        base_storage = InProcessStorageService()
        catalog = InProcessCatalogService()

    # Create column engine
    if storage_type in ('file', 'lsm'):
        cs_data_dir = os.path.join(data_dir, '_column_store')
    else:
        cs_data_dir = None
    column_engine = ColumnStoreEngine(True, cs_data_dir)

    # Wrap in multi-engine storage
    storage = MultiEngineStorageService(base_storage, column_engine, data_dir)

    # Sync column-engine tables loaded from disk
    for tbl in column_engine.list_tables():
        schema = column_engine.get_schema(tbl)
        if not catalog.table_exists(tbl):
            catalog.register_table(tbl, schema)
        storage.register_engine(tbl, 'column')

    if storage_type == 'lsm':
        # Reconcile the persistent catalog with EVERY engine's tables (base LSM
        # store, _lsm_tables/, _btree_tables/, column store). Checking only the
        # base LSM store dropped the catalog entries of engine='lsm'/'btree'
        # tables on reopen. Catalog entries are only unregistered, never data.
        _all_tables = set(storage.list_tables())
        _engine_map = getattr(storage, '_table_engine', {}) or {}
        for tbl in list(catalog.list_tables()):
            if tbl in _all_tables:
                continue
            if _engine_map.get(tbl, 'row') != 'row':
                # The engine map says this table lives in a non-base engine
                # whose files are missing (e.g. a partial restore): keep its
                # catalog options/model instead of deleting them for good.
                import warnings
                warnings.warn(f"lsm catalog: table {tbl!r} is registered to engine "
                              f"{_engine_map[tbl]!r} but its files are missing; "
                              "keeping its catalog entry", RuntimeWarning, stacklevel=2)
                continue
            catalog.unregister_table(tbl)  # dropped / never created in storage
        for tbl in _all_tables:
            if not catalog.table_exists(tbl):
                catalog.register_table(tbl, storage.get_schema(tbl))

    data_model = InProcessDataModelService()
    record_codec = InProcessRecordCodecService()
    index = InProcessIndexService()
    # AUD8-I-5: opt-in idle timeout; the facade passes its rollback as the handler.
    txn = InProcessTransactionService(
        default_txn_timeout_s=config.get("txn_idle_timeout_s"),
        timeout_handler=config.get("txn_timeout_handler"))
    execution = InProcessExecutionService(storage, catalog)

    # Phase 2: Query services
    query_sql = None
    query_json = None
    query_kv = None

    if enable_query:
        query_sql = SQLQueryService(storage, catalog, execution)
        query_json = JSONQueryService(storage, catalog, execution)
        query_kv = KVService(storage, catalog, execution)

    # Phase 3: Recovery services
    recovery = None
    undo_log = None
    compaction = None

    if enable_recovery:
        recovery = WALRecoveryService(storage, catalog, data_model)
        undo_log = InMemoryUndoLogService(storage)

    if enable_compaction and storage_type == 'file':
        compaction = BackgroundCompactionService(storage)

    # Phase 4: Cache, Observability, Replication, Sharding
    cache = None
    buffer_pool = None
    observability = None
    replication = None
    sharding = None

    if enable_cache:
        # AUD24-CACHE-3: `cache_size` (entries, default 1000) and `cache_ttl`
        # (default TTL in seconds for cache_put without ttl=, default 300;
        # None = never expires). Invalid values raise ValueError.
        cache = LRUCacheService(config.get("cache_size", 1000),
                                config.get("cache_ttl", 300))
        if storage_type == 'file':
            buffer_pool = LRUBufferPoolService(100)

    if enable_observability:
        observability = InProcessObservabilityService(1000)

    if enable_replication:
        replication = DataPlaneReplicationService(
            mode=config.get("replication_mode", ReplicationMode.SYNC))

    if enable_sharding:
        if sharding_strategy == 'range':
            sharding = RangeShardingService()
        else:
            sharding = HashShardingService()

    # Phase 5: Blob, Media, Streaming, Vector, Time-Series, Column-Store
    blob = None
    media_api = None
    streaming = None
    vector_index = None
    time_series_engine = None
    column_store_engine = None

    def _make_blob_service() -> ChunkedBlobService:
        blob_dir = (os.path.join(data_dir, '_blobs')
                    if storage_type != 'memory' else None)
        # TS-6: opt-in content-defined chunking / per-store compression (default off).
        return ChunkedBlobService(65536, storage, data_dir=blob_dir,
                                  sync_mode=wal_sync_mode,
                                  chunker=config.get('blob_chunker', 'fixed'),
                                  compression=config.get('blob_compression', 'none'))

    if enable_blob:
        blob = _make_blob_service()

    if enable_media_api:
        if not blob and enable_blob:
            blob = _make_blob_service()
        media_api = MediaAPIService(
            blob, catalog,
            data_dir=(os.path.join(data_dir, '_media')
                      if storage_type != 'memory' and blob is not None else None),
            sync=(wal_sync_mode != 'none'),
            # AUD25-MEDIA-1: no open-time writes and mutators refused for a
            # read-only engine (--read-only / config read_only) or a
            # security-unsynced replication follower.
            read_only=_media_read_only(config, storage_type, data_dir))

    if enable_streaming:
        if not blob and enable_blob:
            blob = _make_blob_service()
        streaming_dir = (os.path.join(data_dir, '_streaming')
                         if storage_type in ('file', 'lsm', 'btree') and data_dir else None)
        streaming = ResumableStreamingService(blob, 262144, data_dir=streaming_dir)

    if enable_vector_index:
        if vector_index_type == 'hnsw':
            # Engine config keys: hnsw_m, hnsw_ef_construction, hnsw_ef_search
            # (defaults 16 / 200 / 50, matching HNSWVectorIndex).
            vector_index = HNSWVectorIndex(
                vector_dimension, vector_metric,
                m=int(config.get("hnsw_m", 16)),
                ef_construction=int(config.get("hnsw_ef_construction", 200)),
                ef_search=int(config.get("hnsw_ef_search", 50)))
        else:
            vector_index = BruteForceVectorIndex(vector_dimension, vector_metric)

    if enable_time_series:
        ts_data_dir = (os.path.join(data_dir, '_time_series')
                       if storage_type in ('file', 'lsm', 'btree') else None)
        time_series_engine = TimeSeriesStorageEngine(604800, 3600, True, ts_data_dir)

    if enable_column_store:
        column_store_engine = column_engine
        execution._column_store = column_engine

    # Phase 7: MVCC, Parallel Execution, Background Tasks
    mvcc_store = None
    snapshot_manager = None
    version_gc = None
    query_thread_pool = None
    parallel_executor = None
    task_scheduler = None

    if enable_mvcc:
        mvcc_store = InProcessVersionStore()
        snapshot_manager = SnapshotManager()
        version_gc = VersionGarbageCollector(mvcc_store, snapshot_manager, 1)

    if enable_parallel_queries:
        query_thread_pool = QueryThreadPool(query_workers)
        parallel_executor = ParallelQueryExecutor(storage, query_workers)

    if enable_background_tasks:
        task_scheduler = BackgroundTaskScheduler(2)

    # Phase 9: Schema evolution
    schema_evolution = None
    if enable_schema_evolution:
        schema_evolution = OnlineDDLService(base_storage, catalog, index)

    # Phase 10 & 14: Procedures, triggers, UDFs
    procedures = None
    triggers = None
    functions = None
    if enable_procedures:
        procedures = ProcedureManager(execution)
        triggers = TriggerManager(execution)
        functions = FunctionManager(execution)

    # Phase 11: Materialized views
    views = None
    if enable_views:
        # Views need a SQL executor even when enable_query=False.
        view_sql = query_sql or SQLQueryService(storage, catalog, execution)
        # AUD4-3: engine-configurable refresh row cap and deadline.
        view_max_rows = config.get("view_max_rows", 1_000_000)
        if (isinstance(view_max_rows, bool) or not isinstance(view_max_rows, int)
                or view_max_rows <= 0):
            raise ValueError("view_max_rows must be a positive integer")
        view_refresh_timeout_s = config.get("view_refresh_timeout_s", 30.0)
        if view_refresh_timeout_s is not None:
            if (isinstance(view_refresh_timeout_s, bool)
                    or not isinstance(view_refresh_timeout_s, (int, float))
                    or not math.isfinite(view_refresh_timeout_s)
                    or view_refresh_timeout_s <= 0):
                raise ValueError(
                    "view_refresh_timeout_s must be a positive finite number or None")
            view_refresh_timeout_s = float(view_refresh_timeout_s)
        views = MaterializedViewManager(execute_query_fn=view_sql.execute,
                                        max_rows=view_max_rows,
                                        refresh_timeout_s=view_refresh_timeout_s)

        def _run_with_relations(query, relations, _qs=view_sql):
            # Private SQL service per call: referenced views' rows are fed in
            # as named relations (CTE slots) without touching shared state.
            local = type(_qs)(_qs._storage, _qs._catalog, _qs._execution)
            for rel, rows in relations.items():
                local._cte_cache[rel.upper()] = [dict(r) for r in rows]
            return local.execute(query)
        views.set_relation_executor(_run_with_relations)

    # Phase 12: Analytics & monitoring
    analytics = None
    health_monitor = None
    alert_manager = None
    if enable_analytics:
        analytics = QueryAnalytics()
        health_monitor = HealthMonitor(query_analytics=analytics)
        alert_manager = AlertManager()

    # Phase 13: Constraints
    constraints = None
    if enable_constraints:
        constraints = ConstraintValidator()

    # Phase 16: Full-text search
    fts = None
    if enable_fts:
        fts = FTSIndex()

    # Phase 18: High availability
    ha = None
    if enable_ha:
        from services.data_plane.optional.ha.interface import ClusterConfig
        ha = ClusterManager(ClusterConfig(cluster_id='default'))

    # Phase 19: Query optimizer + cache + profiler
    optimizer = None
    query_buffer_pool = None
    query_cache = None
    profiler = None
    if enable_optimizer:
        optimizer = QueryOptimizer(base_storage, catalog, index_service=index)
        query_buffer_pool = BufferPool(max_pages=256)
        query_cache = QueryCache(max_entries=1000)
        profiler = QueryProfiler()

    # Phase 21: Administration
    user_manager = None
    role_manager = None
    access_control = None
    backup_manager = None
    monitoring = None
    if enable_admin:
        user_manager = _make_user_manager(config)
        role_manager = RoleManager()
        access_control = AccessControl(user_manager, role_manager)
        # No background thread (the facade's close() does not stop one);
        # providers are polled on demand by get_metrics()/get_health_status().
        _mon_catalog = catalog
        monitoring = MonitoringService(metrics_providers={
            'tables_count': lambda: float(len(_mon_catalog.list_tables())),
        })
        backup_manager = _build_backup_manager(storage, config, data_dir)

    # Phase 23: Distributed transactions
    two_phase_commit = None
    saga = None
    if enable_distributed:
        two_phase_commit = TwoPhaseCommitCoordinator(coordinator_id='coordinator-0')
        saga = SagaOrchestrator()

    reg = FeatureRegistry()
    reg.storage = storage
    reg.catalog = catalog
    reg.execution = execution
    reg.data_model = data_model
    reg.record_codec = record_codec
    reg.index = index
    reg.txn = txn
    reg.query_sql = query_sql
    reg.query_json = query_json
    reg.query_kv = query_kv
    reg.query = query_sql
    reg.recovery = recovery
    reg.undo_log = undo_log
    reg.compaction = compaction
    reg.cache = cache
    reg.buffer_pool = buffer_pool
    reg.observability = observability
    reg.replication = replication
    reg.sharding = sharding
    reg.blob = blob
    reg.media_api = media_api
    reg.streaming = streaming
    reg.vector_index = vector_index
    reg.time_series_engine = time_series_engine
    reg.column_store_engine = column_store_engine
    reg.mvcc_store = mvcc_store
    reg.snapshot_manager = snapshot_manager
    reg.version_gc = version_gc
    reg.query_thread_pool = query_thread_pool
    reg.parallel_executor = parallel_executor
    reg.task_scheduler = task_scheduler
    # Phase 9-23
    reg.schema_evolution = schema_evolution
    reg.procedures = procedures
    reg.triggers = triggers
    reg.functions = functions
    reg.views = views
    reg.analytics = analytics
    reg.health_monitor = health_monitor
    reg.alert_manager = alert_manager
    reg.constraints = constraints
    reg.fts = fts
    reg.ha = ha
    reg.optimizer = optimizer
    reg.query_buffer_pool = query_buffer_pool
    reg.query_cache = query_cache
    reg.profiler = profiler
    reg.user_manager = user_manager
    reg.role_manager = role_manager
    reg.access_control = access_control
    reg.backup_manager = backup_manager
    reg.monitoring = monitoring
    reg.two_phase_commit = two_phase_commit
    reg.saga = saga
    # Security
    if enable_security:
        # AUD14-12-ENG: durable storage keeps a stable HASH masking key.
        col_security = ColumnSecurity(
            hash_key_path=(os.path.join(data_dir, 'mask_hash.key')
                           if storage_type in ('file', 'lsm') else None))
    else:
        col_security = None
    reg.col_security = col_security
    return reg
