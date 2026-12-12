#!/usr/bin/env python3
"""
Universal Database Engine - Main Entry Point

Usage:
    python3 main.py              # Interactive CLI (default)
    python3 main.py cli          # Interactive CLI
    python3 main.py serve        # HTTP gateway on :8080
    python3 main.py demo         # Run example application
    python3 main.py bench        # Run performance benchmarks
    python3 main.py version      # Show version info
    python3 main.py init         # Initialize data directory
    python3 main.py status       # Check server status

Configuration at startup (precedence: CLI flags > env vars > config file >
defaults; on SIGHUP reload see below):
    python3 main.py cli --storage-type file --data-dir ./mydata
    python3 main.py serve --host 0.0.0.0 --port 9090
    python3 main.py --config /path/to/config.json cli

    DATABASE_STORAGE_TYPE=file DATABASE_DATA_DIR=./mydata python3 main.py cli

Config file search order (later overrides earlier):
    /etc/database/database.json -> ~/.database.json -> ./database.json
    -> <data_dir>/config/database.json (written by ``init``; data_dir from
       --data-dir / DATABASE_DATA_DIR, else ./data)

SIGHUP reload: the config is re-read with precedence env > config file > keep
current, for both ``read_only`` (AUD16-17) and ``log_level`` (AUD16-LOGLEVEL).
``--read-only`` and ``--log-level`` apply at startup only and are not
re-applied on reload: e.g. ``"read_only": false`` clears a ``--read-only``
start, and DATABASE_LOG_LEVEL replaces a ``--log-level`` start level on the
first SIGHUP. When neither env nor file sets a key, the current value is kept.
"""

import argparse
import json
import logging
import os
import signal
import sys
import time

VERSION = "1.0.0"
DEFAULT_DATA_DIR = "./data"


class StartupError(Exception):
    """A startup problem reported as one line on stderr (no traceback).

    ``code`` is the process exit status (1 runtime, 2 usage/config).
    """

    def __init__(self, message: str, code: int = 2) -> None:
        super().__init__(message)
        self.code = code
AUTHOR = "Abhinav Priyadarshi Pandey"

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

_log = logging.getLogger("database")


def _setup_logging(level_name: str = "INFO") -> None:
    """Configure structured logging with configurable level."""
    root = logging.getLogger("database")
    root.setLevel(level_name.upper())

    # Ensure there is exactly one StreamHandler with a structured formatter
    # so tests can inspect handler.formatter._fmt.
    if not root.handlers:
        handler = logging.StreamHandler()
        root.addHandler(handler)
    else:
        handler = root.handlers[-1]

    fmt = "%(asctime)s %(levelname)s %(name)s %(message)s"
    handler.setFormatter(logging.Formatter(fmt))


# ---------------------------------------------------------------------------
# PID file management
# ---------------------------------------------------------------------------

def _pid_path(data_dir: str) -> str:
    """Return path to PID file."""
    return os.path.join(data_dir, "database.pid")


def _write_pid(data_dir: str) -> str:
    """Write current PID to file.  Returns the path written."""
    path = _pid_path(data_dir)
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w") as f:
        f.write(str(os.getpid()))
    return path


def _read_pid(data_dir: str) -> int | None:
    """Read PID from file.  Returns None if missing or invalid."""
    path = _pid_path(data_dir)
    if not os.path.isfile(path):
        return None
    try:
        with open(path) as f:
            return int(f.read().strip())
    except (ValueError, OSError):
        return None


def _is_pid_alive(pid: int) -> bool:
    """Check whether a process with *pid* is running."""
    try:
        os.kill(pid, 0)
        return True
    except (OSError, ProcessLookupError):
        return False


def _remove_pid(data_dir: str) -> None:
    """Remove PID file if it exists."""
    path = _pid_path(data_dir)
    try:
        os.remove(path)
    except FileNotFoundError:
        pass


def _check_stale_pid(data_dir: str) -> None:
    """Warn or abort if a PID file already exists."""
    pid = _read_pid(data_dir)
    if pid is None:
        return
    if _is_pid_alive(pid):
        print(f"Error: server already running (PID {pid}).  "
              f"Remove {_pid_path(data_dir)} if stale.", file=sys.stderr)
        sys.exit(1)
    else:
        _log.warning("Removing stale PID file (PID %d no longer running)", pid)
        _remove_pid(data_dir)


# ---------------------------------------------------------------------------
# Startup banner
# ---------------------------------------------------------------------------

def _print_banner(config: dict, pid: int) -> None:
    """Print Redis/PostgreSQL-style startup summary."""
    st = config.get("storage_type", "memory")
    dd = config.get("data_dir", "./data")
    ro = config.get("read_only", False)

    features = []
    if config.get("enable_cache", True):
        features.append("cache")
    if config.get("enable_column_store", False):
        features.append("column-store+SIMD")
    if config.get("enable_time_series", False):
        features.append("time-series")
    if config.get("enable_vector_index", False):
        vit = config.get("vector_index_type", "brute_force")
        vdim = config.get("vector_dimension", 128)
        vm = config.get("vector_metric", "cosine")
        features.append(f"vector-index({vit},d={vdim},{vm})")
    if config.get("enable_mvcc", False):
        features.append("MVCC")
    if config.get("enable_parallel_queries", False):
        workers = config.get("query_workers", 4)
        features.append(f"parallel-query(workers={workers})")
    if config.get("enable_replication", False):
        features.append("replication")
    if config.get("enable_sharding", False):
        strategy = config.get("sharding_strategy", "hash")
        features.append(f"sharding({strategy})")
    if config.get("enable_compaction", False):
        features.append("compaction")
    if config.get("enable_background_tasks", False):
        features.append("background-tasks")
    if config.get("enable_blob", True):
        features.append("blob")
    if config.get("enable_streaming", True):
        features.append("streaming")

    print("=" * 56)
    print(f"  Universal Database Engine v{VERSION}")
    print(f"  Author:       {AUTHOR}")
    print(f"  PID:          {pid}")
    print(f"  Storage:      {st}")
    print(f"  Data dir:     {dd}")
    if ro:
        print(f"  Mode:         READ-ONLY")
    if features:
        print(f"  Features:     {', '.join(features)}")
    print("=" * 56)


# ---------------------------------------------------------------------------
# Config loading
# ---------------------------------------------------------------------------

_CONFIG_SEARCH_PATHS = [
    "/etc/database/database.json",
    os.path.expanduser("~/.database.json"),
    os.path.join(os.getcwd(), "database.json"),
]

_ENV_MAP = {
    "DATABASE_STORAGE_TYPE": "storage_type",
    "DATABASE_DATA_DIR":     "data_dir",
    "DATABASE_PORT":         "port",
    "DATABASE_HOST":         "host",
    "DATABASE_LOG_LEVEL":    "log_level",
    "DATABASE_READ_ONLY":    "read_only",
}


def _read_config_file(path: str) -> dict:
    """Read one JSON config file; malformed content raises StartupError."""
    try:
        with open(path, "r") as f:
            data = json.load(f)
    except (OSError, ValueError) as exc:
        raise StartupError(f"invalid config file {path}: {exc}", 2)
    if not isinstance(data, dict):
        raise StartupError(f"invalid config file {path}: top level must be a JSON object", 2)
    return data


def _data_dir_config_path(data_dir: str) -> str:
    """Path of the config file ``init`` writes inside *data_dir*."""
    return os.path.join(data_dir, "config", "database.json")


def load_config(args: argparse.Namespace, reload: bool = False) -> dict:
    """Load configuration.

    Startup (``reload=False``): CLI > env vars > config file > defaults.

    ``reload=True`` (SIGHUP): env > config file > keep current for
    ``read_only`` (AUD16-17) and ``log_level`` (AUD16-LOGLEVEL).
    ``--read-only`` and ``--log-level`` are startup-only flags and are not
    re-applied; when neither env nor file sets the key it is absent from the
    result and the caller keeps the running value.

    Without ``--config`` the standard paths are searched, then the
    ``<data_dir>/config/database.json`` written by ``init`` (data_dir from
    ``--data-dir`` / ``DATABASE_DATA_DIR``, else ``./data``).

    Returns a dict of DatabaseEngine constructor kwargs plus extras
    (host, port, log_level, read_only) consumed by main().

    Raises:
        StartupError: unreadable/malformed config file or bad env value.
    """
    config: dict = {}

    # --- Config file(s) ---
    if args.config is not None:
        # Explicit --config flag: use only that file
        if os.path.isfile(args.config):
            config = _read_config_file(args.config)
        else:
            raise StartupError(f"config file not found: {args.config}", 1)
    else:
        # Search standard locations (later files override earlier)
        dd = (getattr(args, "data_dir", None)
              or os.environ.get("DATABASE_DATA_DIR") or DEFAULT_DATA_DIR)
        paths = list(_CONFIG_SEARCH_PATHS) + [_data_dir_config_path(dd)]
        seen = set()
        for path in paths:
            real = os.path.realpath(path)
            if real in seen:
                continue
            seen.add(real)
            if os.path.isfile(path):
                _log.debug("Loading config from %s", path)
                config.update(_read_config_file(path))

    # --- Environment variables ---
    for env_key, cfg_key in _ENV_MAP.items():
        val = os.environ.get(env_key)
        if val is not None:
            # Cast booleans and ints
            if cfg_key == "read_only":
                config[cfg_key] = val.lower() in ("1", "true", "yes")
            elif cfg_key == "port":
                try:
                    port = int(val)
                except ValueError:
                    raise StartupError(f"invalid {env_key}={val!r}: must be an integer", 2)
                if not 0 <= port <= 65535:
                    raise StartupError(f"invalid {env_key}={val!r}: must be 0-65535", 2)
                config[cfg_key] = port
            else:
                config[cfg_key] = val

    # --- CLI flag overrides ---
    if args.storage_type is not None:
        config["storage_type"] = args.storage_type
    if args.data_dir is not None:
        config["data_dir"] = args.data_dir
    if getattr(args, "read_only", False) and not reload:
        config["read_only"] = True
    # AUD16-LOGLEVEL: --log-level is startup-only (CLI > env > file); on
    # reload (SIGHUP) env > file, and when neither sets it the caller keeps
    # the current level.
    cli_level = getattr(args, "log_level", None)
    if cli_level is not None and not reload:
        config["log_level"] = cli_level

    # Feature flag overrides from CLI
    enable_all = getattr(args, "enable_all", False)
    if enable_all or getattr(args, "enable_column_store", False):
        config["enable_column_store"] = True
    if enable_all or getattr(args, "enable_time_series", False):
        config["enable_time_series"] = True
    if enable_all or getattr(args, "enable_vector_index", False):
        config["enable_vector_index"] = True
    if enable_all or getattr(args, "enable_mvcc", False):
        config["enable_mvcc"] = True
    if enable_all or getattr(args, "enable_parallel_queries", False):
        config["enable_parallel_queries"] = True
    if enable_all or getattr(args, "enable_replication", False):
        config["enable_replication"] = True
    if enable_all or getattr(args, "enable_sharding", False):
        config["enable_sharding"] = True
    if enable_all or getattr(args, "enable_compaction", False):
        config["enable_compaction"] = True
    if enable_all or getattr(args, 'enable_background_tasks', False):
        config["enable_background_tasks"] = True
    if enable_all or getattr(args, 'enable_ha', False):
        config["enable_ha"] = True

    # Vector tuning
    if getattr(args, 'vector_dimension', None) is not None:
        config["vector_dimension"] = args.vector_dimension
    if getattr(args, 'vector_metric', None) is not None:
        config["vector_metric"] = args.vector_metric
    if getattr(args, 'vector_index_type', None) is not None:
        config["vector_index_type"] = args.vector_index_type

    # Sharding strategy
    if getattr(args, 'sharding_strategy', None) is not None:
        config["sharding_strategy"] = args.sharding_strategy

    # Parallel query workers
    if getattr(args, 'query_workers', None) is not None:
        config["query_workers"] = args.query_workers
    return config


# ---------------------------------------------------------------------------
# Engine creation with structured startup sequence
# ---------------------------------------------------------------------------

def create_engine(config: dict):
    """Create a DatabaseEngine with structured startup logging."""
    from engine.database_engine import DatabaseEngine

    st = config.get("storage_type", "memory")
    dd = config.get("data_dir", "./data")

    # Auto-enable engines based on storage_type shortcut
    enable_ts = config.get("enable_time_series", False)
    enable_cs = config.get("enable_column_store", False)
    if st == "timeseries":
        enable_ts = True
        config["storage_type"] = "memory"
    if st == "column":
        enable_cs = True
        config["storage_type"] = "memory"
    config["enable_time_series"] = enable_ts
    config["enable_column_store"] = enable_cs

    _log.info("Phase 1/4: Configuration loaded  (storage=%s, data_dir=%s)", st, dd)

    t0 = time.monotonic()
    _log.info("Phase 2/4: Initializing storage engine...")
    engine = DatabaseEngine(config)
    elapsed = (time.monotonic() - t0) * 1000
    _log.info("Phase 3/4: Storage initialized    (%.1f ms)", elapsed)

    if config.get("read_only"):
        engine._read_only = True

    _log.info("Phase 4/4: Ready for connections")
    return engine


# ---------------------------------------------------------------------------
# Argument parsing
# ---------------------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(
        prog="database",
        description=f"Universal Database Engine v{VERSION}",
    )
    parser.add_argument(
        "--config", default=None,
        help="Config file path (default: search standard locations)",
    )
    parser.add_argument(
        "--storage-type", dest="storage_type", default=None,
        choices=["memory", "file", "lsm", "btree"],
        help="Storage engine type (default: memory)",
    )
    parser.add_argument(
        "--data-dir", dest="data_dir", default=None,
        help="Data directory for file-backed storage (default: ./data)",
    )
    parser.add_argument(
        "--read-only", dest="read_only", action="store_true", default=False,
        help="Start in read-only mode (reject all writes)",
    )
    parser.add_argument(
        "--log-level", dest="log_level", default=None,
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        help="Logging verbosity (default: INFO)",
    )
    # Feature flags
    parser.add_argument(
        "--enable-column-store", dest="enable_column_store", action="store_true", default=False,
        help="Enable column-store engine (OLAP analytics, SIMD vectorized ops)",
    )
    parser.add_argument(
        "--enable-time-series", dest="enable_time_series", action="store_true", default=False,
        help="Enable time-series storage engine (IoT, metrics, retention policies)",
    )
    parser.add_argument(
        "--enable-vector-index", dest="enable_vector_index", action="store_true", default=False,
        help="Enable vector similarity index (brute-force or HNSW)",
    )
    parser.add_argument(
        "--enable-mvcc", dest="enable_mvcc", action="store_true", default=False,
        help="Enable MVCC snapshot isolation (multi-version concurrency)",
    )
    parser.add_argument(
        "--enable-parallel", dest="enable_parallel_queries", action="store_true", default=False,
        help="Enable parallel query execution (multi-threaded scans)",
    )
    parser.add_argument(
        "--enable-replication", dest="enable_replication", action="store_true", default=False,
        help="Enable single-leader replication",
    )
    parser.add_argument(
        "--enable-sharding", dest="enable_sharding", action="store_true", default=False,
        help="Enable hash/range sharding for distributed tables",
    )
    parser.add_argument(
        "--enable-compaction", dest="enable_compaction", action="store_true", default=False,
        help="Enable background compaction (file-backed storage)",
    )
    parser.add_argument(
        "--enable-background-tasks", dest="enable_background_tasks", action="store_true", default=False,
        help="Enable background maintenance task scheduler (GC, WAL flush, stats)",
    )
    parser.add_argument(
        "--enable-all", dest="enable_all", action="store_true", default=False,
        help="Enable ALL feature flags above (column-store, time-series, vector, MVCC, "
             "parallel, replication, sharding, compaction, background-tasks, HA)",
    )
    parser.add_argument(
        "--enable-ha", dest="enable_ha", action="store_true", default=False,
        help="Enable the HA cluster manager (engine option enable_ha; "
             "local node membership only, no Raft)",
    )

    # Vector index tuning
    parser.add_argument(
        "--vector-dimension", dest="vector_dimension", type=int, default=None,
        help="Vector index dimensionality (default: 128)",
    )
    parser.add_argument(
        "--vector-metric", dest="vector_metric", default=None,
        choices=["cosine", "euclidean", "dot_product"],
        help="Distance metric for vector search (default: cosine)",
    )
    parser.add_argument(
        "--vector-index-type", dest="vector_index_type", default=None,
        choices=["brute_force", "hnsw"],
        help="Vector index algorithm: brute_force (exact) or hnsw (approximate, default: brute_force)",
    )

    # Sharding strategy
    parser.add_argument(
        "--sharding-strategy", dest="sharding_strategy", default=None,
        choices=["hash", "range"],
        help="Sharding strategy when --enable-sharding is set (default: hash)",
    )

    # Parallel query workers
    parser.add_argument(
        "--query-workers", dest="query_workers", type=int, default=None,
        help="Number of worker threads for parallel queries (default: 4)",
    )

    subparsers = parser.add_subparsers(dest="command")

    subparsers.add_parser("cli", help="Interactive command-line interface")
    subparsers.add_parser("shell", help="Alias for cli")

    serve_parser = subparsers.add_parser("serve", help="Start HTTP gateway server")
    serve_parser.add_argument("--host", default=None, help="Bind host (default: 127.0.0.1)")
    serve_parser.add_argument("--port", type=int, default=None, help="Bind port (default: 8080)")
    serve_parser.add_argument("--allowed-hosts", default=None,
                              help="Comma-separated extra Host header values "
                                   "(env DB_GATEWAY_ALLOWED_HOSTS)")
    serve_parser.add_argument("--daemonize", action="store_true", default=False,
                              help="Fork to background (daemon mode)")

    subparsers.add_parser("demo", help="Run example application")
    subparsers.add_parser("bench", help="Run performance benchmarks")
    subparsers.add_parser("version", help="Show version and feature info")

    init_parser = subparsers.add_parser("init", help="Initialize data directory structure")
    init_parser.add_argument("--data-dir", dest="init_data_dir", default=None,
                             help="Data directory to initialize (default: the global "
                                  "--data-dir, DATABASE_DATA_DIR, or ./data)")

    subparsers.add_parser("status", help="Check if server is running")

    cluster_parser = subparsers.add_parser("cluster", help="Cluster management commands")
    cluster_sub = cluster_parser.add_subparsers(dest="cluster_command")
    cluster_sub.add_parser("status", help="Show cluster node status")
    cluster_sub.add_parser("replication-info", help="Show replication topology and lag")

    args = parser.parse_args()

    # Default to cli if no command given
    if args.command is None:
        args.command = "cli"
    if args.command == "shell":
        args.command = "cli"

    return args


# ---------------------------------------------------------------------------
# Subcommands
# ---------------------------------------------------------------------------

def show_version() -> None:
    """Display version and feature summary."""
    print(f"Universal Database Engine v{VERSION}")
    print(f"Created by: {AUTHOR}")
    print()
    print("Storage Engines:")
    print("  - Row Store     (memory / file-backed)")
    print("  - Column Store  (analytics-optimized)")
    print("  - LSM Tree      (write-optimized)")
    print("  - B+Tree        (balanced read/write)")
    print("  - Time-Series   (temporal data)")
    print()
    print("Features: SQL, transactions, MVCC, indexes, replication,")
    print("          sharding, full-text search, vector search, WAL,")
    print("          stored procedures, triggers, views, CDC, HA")
    print()
    print("Pure Python - zero external dependencies")


def run_init(data_dir: str) -> None:
    """Initialize data directory structure (like PostgreSQL initdb)."""
    subdirs = ["wal", "tables", "config", "backups", "logs"]
    if os.path.isdir(data_dir) and os.listdir(data_dir):
        print(f"Data directory '{data_dir}' already exists and is not empty.")
        print("Use a different --data-dir or remove existing data.")
        sys.exit(1)

    os.makedirs(data_dir, exist_ok=True)
    for sub in subdirs:
        os.makedirs(os.path.join(data_dir, sub), exist_ok=True)

    # Write default config template
    default_config = {
        "storage_type": "memory",
        "data_dir": data_dir,
        "enable_cache": True,
        "enable_observability": True,
    }
    config_path = os.path.join(data_dir, "config", "database.json")
    with open(config_path, "w") as f:
        json.dump(default_config, f, indent=2)
        f.write("\n")

    print(f"Initialized data directory: {data_dir}/")
    for sub in subdirs:
        print(f"  {sub}/")
    print(f"\nDefault config written to {config_path}")
    print("  (read automatically when the server starts with this --data-dir)")
    print("Start the server with (global options go before the command):")
    print(f"  python3 main.py --data-dir {data_dir} serve")


def run_status(data_dir: str) -> None:
    """Check if a server is running via PID file."""
    pid = _read_pid(data_dir)
    if pid is None:
        print("No server running (no PID file found)")
        sys.exit(1)
    if _is_pid_alive(pid):
        print(f"Server is running (PID {pid})")
        print(f"  PID file: {_pid_path(data_dir)}")
    else:
        print(f"Server is NOT running (stale PID {pid})")
        print(f"  Stale PID file: {_pid_path(data_dir)}")
        sys.exit(1)


def run_cli(engine) -> None:
    """Run interactive CLI with the given engine."""
    from db_cli import run_shell
    run_shell(engine)


def run_cluster_status(engine) -> None:
    """Show cluster node status (like CockroachDB ``node status``)."""
    registry = getattr(engine, '_registry', None)
    print("Note: this is a fresh local engine in this process, not a query "
          "of a running server.")

    # Raft state (the engine registry does not wire a Raft node today)
    raft = getattr(registry, 'raft', None) if registry else None
    ha = getattr(registry, 'ha', None) if registry else None
    if ha is not None and hasattr(ha, 'get_stats'):
        stats = ha.get_stats()
        print("HA Cluster Manager")
        print("-" * 40)
        for k in sorted(stats):
            print(f"  {k}: {stats[k]}")
    if raft is not None and hasattr(raft, 'get_state'):
        state = raft.get_state()
        print("Raft Cluster Status")
        print("-" * 40)
        print(f"  Node ID:      {state.get('node_id', 'N/A')}")
        print(f"  Role:         {state.get('role', 'N/A')}")
        print(f"  Term:         {state.get('current_term', 'N/A')}")
        print(f"  Leader:       {state.get('leader_id', 'N/A')}")
        print(f"  Commit index: {state.get('commit_index', 'N/A')}")
        print(f"  Log length:   {state.get('log_length', 'N/A')}")
        print(f"  Running:      {state.get('running', 'N/A')}")
    else:
        if ha is None:
            print("HA not configured (start with --enable-ha or config enable_ha: true)")
        print("Raft: not wired into the engine (no Raft node is started by main.py)")


def run_cluster_replication_info(engine) -> None:
    """Show replication topology (like Redis ``INFO replication``)."""
    registry = getattr(engine, '_registry', None)

    print("Note: this is a fresh local engine in this process, not a query "
          "of a running server.")
    replication = getattr(registry, 'replication', None) if registry else None
    if replication is not None and hasattr(replication, 'get_stats'):
        stats = replication.get_stats()
        print("Replication Info")
        print("-" * 40)
        print(f"  Role:               {stats.get('role', 'N/A')}")
        print(f"  Mode:               {stats.get('mode', 'N/A')}")
        print(f"  Followers:          {stats.get('followers', 0)}")
        print(f"  Current LSN:        {stats.get('current_lsn', 'N/A')}")
        print(f"  Ops replicated:     {stats.get('operations_replicated', 0)}")
        print(f"  Replication failures: {stats.get('replication_failures', 0)}")

        follower_details = stats.get('follower_details', {})
        if follower_details:
            print()
            print("  Followers:")
            for fid, info in follower_details.items():
                print(f"    {fid}:")
                print(f"      Endpoint:    {info.get('endpoint', 'N/A')}")
                print(f"      State:       {info.get('state', 'N/A')}")
                print(f"      LSN lag:     {info.get('lsn_lag', 'N/A')}")
                print(f"      Lag (sec):   {info.get('lag_seconds', 'N/A'):.1f}"
                      if isinstance(info.get('lag_seconds'), (int, float))
                      else f"      Lag (sec):   N/A")
    else:
        print("Replication not configured (start with --enable-replication or "
              "config enable_replication: true)")


def _preflight_serve(host: str, port, allowed_hosts) -> None:
    """Validate serve options before any engine exists (StartupError on failure)."""
    from http_gateway import _check_token_strength
    if not isinstance(port, int) or isinstance(port, bool) or not 0 <= port <= 65535:
        raise StartupError(f"invalid port {port!r}: must be an integer 0-65535", 2)
    token = os.environ.get("DB_GATEWAY_TOKEN")
    try:
        _check_token_strength(token, None)
    except ValueError as exc:
        raise StartupError(f"invalid DB_GATEWAY_TOKEN: {exc}", 2)
    if not token and host not in ("127.0.0.1", "localhost", "::1"):
        raise StartupError(
            f"refusing to serve {host} without auth: set DB_GATEWAY_TOKEN "
            "(python3 -c 'import secrets; print(secrets.token_urlsafe(32))')", 2)


def run_server(engine, host: str, port: int, data_dir: str,
               daemonize: bool = False, allowed_hosts=None,
               _ready=None) -> None:
    """Run HTTP gateway with a PID file.

    ``daemonize`` is accepted for backward compatibility but is handled by
    ``main()`` BEFORE the engine is created (AUD16-2); here it is ignored.
    The PID file is written by the process that runs the gateway.

    ``allowed_hosts``: list or comma-separated string of extra Host values;
    defaults to env ``DB_GATEWAY_ALLOWED_HOSTS``.
    """
    from http_gateway import run_server as _run_server, parse_allowed_hosts

    if isinstance(allowed_hosts, str) or allowed_hosts is None:
        allowed_hosts = parse_allowed_hosts(
            allowed_hosts or os.environ.get("DB_GATEWAY_ALLOWED_HOSTS"))

    if engine is None:
        # Never publish a PID for a process that has no engine (AUD16-2 r2).
        raise StartupError("engine was not created; refusing to start the server", 1)
    _check_stale_pid(data_dir)
    pid_file = _write_pid(data_dir)
    _log.info("PID file written: %s", pid_file)

    try:
        _run_server(engine, host, port, allowed_hosts=allowed_hosts or None,
                    _ready=_ready)
    finally:
        _remove_pid(data_dir)


def _daemonize() -> int:
    """Fork to background (Unix double-fork) BEFORE the engine is created.

    The original process waits on a pipe for the final child's status and
    leaves via ``os._exit`` (no finally blocks, no atexit, no engine close);
    the intermediate child also leaves via ``os._exit``.  Returns, in the
    final child only, the write end of the status pipe: write ``b"OK\\n"``
    once listening, or ``b"ERR <msg>\\n"``, then close it.
    """
    if os.name != "posix":
        raise StartupError("--daemonize is only supported on Unix/Linux", 2)

    sys.stdout.flush()
    sys.stderr.flush()
    rfd, wfd = os.pipe()

    pid = os.fork()
    if pid > 0:
        # Original process: report the daemon's startup result.
        os.close(wfd)
        import select as _select
        try:
            ready_timeout = float(os.environ.get("DATABASE_DAEMON_READY_TIMEOUT", "120"))
        except ValueError:
            ready_timeout = 120.0
        deadline = time.monotonic() + max(1.0, ready_timeout)
        chunks = []
        timed_out = False
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                timed_out = True
                break
            try:
                r, _, _ = _select.select([rfd], [], [], remaining)
            except InterruptedError:
                continue
            if not r:
                timed_out = True
                break
            try:
                b = os.read(rfd, 4096)
            except InterruptedError:
                continue
            if not b:
                break
            chunks.append(b)
            if b"\n" in b:
                break  # one status line is all the daemon sends
        os.close(rfd)
        try:
            os.waitpid(pid, 0)  # intermediate child exits right after forking
        except ChildProcessError:
            pass
        if timed_out:
            print(f"Error: daemon did not report ready within {ready_timeout:.0f}s "
                  f"(set DATABASE_DAEMON_READY_TIMEOUT); check the log", file=sys.stderr)
            sys.stderr.flush()
            os._exit(1)
        msg = b"".join(chunks).decode("utf-8", "replace").strip()
        if msg.startswith("OK"):
            print(f"Daemon started{msg[2:]}")
            sys.stdout.flush()
            os._exit(0)
        err = msg[4:] if msg.startswith("ERR ") else "daemon exited during startup"
        print(f"Error: {err}", file=sys.stderr)
        sys.stderr.flush()
        os._exit(1)

    os.close(rfd)
    os.setsid()

    # Second fork
    pid = os.fork()
    if pid > 0:
        os._exit(0)

    # Redirect stdin/stdout/stderr to /dev/null
    devnull = os.open(os.devnull, os.O_RDWR)
    os.dup2(devnull, 0)
    os.dup2(devnull, 1)
    os.dup2(devnull, 2)
    os.close(devnull)
    return wfd


def _status_write(status: dict, text: str) -> None:
    """Write one status line to the daemon status pipe and close it (idempotent).

    ``status`` is ``{"fd": int | None}``; the fd is cleared after the first
    write so a reused descriptor number is never closed twice.
    """
    fd = status.get("fd")
    status["fd"] = None
    if fd is None:
        return
    try:
        os.write(fd, (text.replace("\n", " ") + "\n").encode("utf-8", "replace"))
    except OSError:
        pass
    try:
        os.close(fd)
    except OSError:
        pass


# ---------------------------------------------------------------------------
# Main entry point
# ---------------------------------------------------------------------------

def main() -> None:
    """Main entry point: one-line errors (exit 1/2) for startup failures."""
    try:
        _main()
    except StartupError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        sys.exit(exc.code)


def _main() -> None:
    """Main entry point body."""
    args = parse_args()

    # Commands that don't need an engine or config
    if args.command == "version":
        show_version()
        return

    if args.command == "bench":
        from benchmarks import run_benchmarks
        run_benchmarks()
        return

    if args.command == "demo":
        from example_app import run_demo as _run_demo
        _run_demo()
        return

    if args.command == "init":
        run_init(getattr(args, "init_data_dir", None) or args.data_dir
                 or os.environ.get("DATABASE_DATA_DIR") or DEFAULT_DATA_DIR)
        return

    # Load config (file -> env -> CLI)
    config = load_config(args)

    # Setup logging
    log_level = args.log_level or config.get("log_level", "INFO")
    try:
        _setup_logging(str(log_level))
    except ValueError:
        raise StartupError(f"invalid log level {log_level!r}", 2)

    data_dir = config.get("data_dir", DEFAULT_DATA_DIR)

    if args.command == "status":
        run_status(data_dir)
        return

    # Resolve host/port from config (env/file) then CLI override
    host = config.get("host", "127.0.0.1")
    port = config.get("port", 8080)
    if getattr(args, "host", None) is not None:
        host = args.host
    if getattr(args, "port", None) is not None:
        port = args.port

    status_fd = {"fd": None}
    if args.command == "serve":
        _preflight_serve(host, port, getattr(args, "allowed_hosts", None))
        if getattr(args, "daemonize", False):
            # Refuse early if a live server already owns the PID file.
            _check_stale_pid(data_dir)
            # Banner once, from the foreground process, before forking.
            _print_banner(config, os.getpid())
            status_fd["fd"] = _daemonize()
        else:
            _print_banner(config, os.getpid())
    else:
        _print_banner(config, os.getpid())

    # Create engine with structured startup (in the final daemon child when
    # daemonizing, so that process holds the data_dir lock).
    try:
        engine = create_engine(config)
    except Exception as exc:
        from engine.dir_lock import DataDirLockedError
        msg = (f"data directory is locked by another engine: {exc}"
               if isinstance(exc, DataDirLockedError)
               else f"engine startup failed: {type(exc).__name__}: {exc}")
        _status_write(status_fd, "ERR " + msg)
        raise StartupError(msg, 1)

    # --- Signal handlers ---
    def shutdown_handler(signum, frame):
        _log.info("Received signal %d, shutting down...", signum)
        engine.close()
        _remove_pid(data_dir)
        sys.exit(0)

    def reload_handler(signum, frame):
        _log.info("Received SIGHUP, reloading configuration...")
        try:
            new_config = load_config(args, reload=True)
            # Update runtime-changeable params
            # AUD16-LOGLEVEL: env > file > keep current.
            if new_config.get("log_level") is not None:
                _setup_logging(new_config["log_level"])
            if new_config.get("read_only") is not None:
                engine._read_only = bool(new_config["read_only"])
                _log.info("Read-only mode: %s", engine._read_only)
            _log.info("Configuration reloaded successfully")
        except Exception as exc:
            _log.error("Failed to reload config: %s", exc)

    signal.signal(signal.SIGTERM, shutdown_handler)
    if hasattr(signal, "SIGHUP"):
        signal.signal(signal.SIGHUP, reload_handler)

    owns_pid = False
    try:
        if args.command == "cli":
            run_cli(engine)
        elif args.command == "serve":
            def _ready(_server=None):
                _status_write(status_fd, f"OK (PID {os.getpid()}, "
                                         f"http://{host}:{_server.server_address[1] if _server else port})")
            owns_pid = True
            try:
                run_server(engine, host, port, data_dir,
                           allowed_hosts=getattr(args, "allowed_hosts", None),
                           _ready=_ready)
            except ValueError as exc:
                _status_write(status_fd, f"ERR {exc}")
                raise StartupError(str(exc), 2)
            except OSError as exc:
                _status_write(status_fd, f"ERR cannot bind {host}:{port}: {exc}")
                raise StartupError(f"cannot bind {host}:{port}: {exc}", 1)
        elif args.command == "cluster":
            cluster_cmd = getattr(args, "cluster_command", None)
            if cluster_cmd == "status":
                run_cluster_status(engine)
            elif cluster_cmd == "replication-info":
                run_cluster_replication_info(engine)
            else:
                print("Usage: main.py cluster {status|replication-info}")
    except KeyboardInterrupt:
        _log.info("Interrupted, shutting down...")
    finally:
        _status_write(status_fd, "ERR server stopped during startup")
        engine.close()
        if owns_pid:
            _remove_pid(data_dir)


# NOTE: In compiled (AOT) mode, the build system calls _user_main directly.
# This guard is only needed for interpreted mode.
if __name__ == "__main__":
    main()
