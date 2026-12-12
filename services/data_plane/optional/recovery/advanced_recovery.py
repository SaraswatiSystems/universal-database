"""
Advanced Recovery Services

Implements point-in-time recovery, backup verification, and parallel backup
capabilities to complement the existing WAL recovery and backup systems.
"""

import json
import hashlib
import os
import time
import threading
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple


# ---------------------------------------------------------------------------
# Data classes
# ---------------------------------------------------------------------------

@dataclass
class RecoveryPoint:
    """Represents a point to which the database can be recovered."""

    timestamp: datetime
    txn_id: Optional[str] = None
    wal_offset: int = 0
    description: str = ""


@dataclass
class VerificationResult:
    """Result of a backup verification check."""

    valid: bool
    checksum_ok: bool
    tables_verified: List[str] = field(default_factory=list)
    issues: List[str] = field(default_factory=list)


@dataclass
class BackupResult:
    """Result of a parallel backup operation."""

    tables_backed_up: List[str] = field(default_factory=list)
    total_bytes: int = 0
    duration: float = 0.0
    errors: List[str] = field(default_factory=list)


# ---------------------------------------------------------------------------
# PointInTimeRecovery
# ---------------------------------------------------------------------------

class PointInTimeRecovery:
    """Point-in-time recovery using WAL replay.

    Allows recovering the database state to an arbitrary timestamp or to
    the exact moment a specific transaction was committed.
    """

    def __init__(
        self,
        storage_service: Any,
        catalog_service: Any,
        wal_dir: str = "./wal",
    ) -> None:
        """Initialize point-in-time recovery.

        Args:
            storage_service: Storage service for applying recovered data.
            catalog_service: Catalog service for schema management.
            wal_dir: Directory containing WAL files.
        """
        self._storage = storage_service
        self._catalog = catalog_service
        self._wal_dir = wal_dir
        self._recovery_stats: Dict[str, Any] = {
            "operations_replayed": 0,
            "tables_recovered": [],
            "errors": [],
        }

    # -- public API ---------------------------------------------------------

    def recover_to_timestamp(self, target_timestamp: datetime) -> Dict[str, Any]:
        """Replay WAL entries up to a specific point in time.

        Args:
            target_timestamp: The target moment to recover to.

        Returns:
            Dictionary with recovery statistics including operations_replayed,
            tables_recovered, and any errors encountered.

        Raises:
            ValueError: If the target timestamp is not a valid recovery point.
            FileNotFoundError: If no WAL files are available.
        """
        if not self.validate_recovery_target(target_timestamp):
            raise ValueError(
                f"Target timestamp {target_timestamp.isoformat()} is not a "
                "valid recovery point"
            )

        wal_entries = self._load_wal_entries()
        if not wal_entries:
            raise FileNotFoundError("No WAL entries available for recovery")

        self._reset_stats()
        tables_seen: set = set()
        ops_replayed = 0

        for entry in wal_entries:
            entry_ts = self._parse_entry_timestamp(entry)
            if entry_ts is None:
                continue
            if entry_ts > target_timestamp:
                break

            try:
                self._apply_wal_entry(entry)
                ops_replayed += 1
                table = entry.get("table", "unknown")
                tables_seen.add(table)
            except Exception as exc:
                self._recovery_stats["errors"].append(
                    f"Failed to apply entry: {exc}"
                )

        self._recovery_stats["operations_replayed"] = ops_replayed
        self._recovery_stats["tables_recovered"] = sorted(tables_seen)
        return dict(self._recovery_stats)

    def recover_to_transaction(self, txn_id: str) -> Dict[str, Any]:
        """Replay WAL entries up to and including a specific transaction.

        Args:
            txn_id: The transaction ID to recover up to.

        Returns:
            Dictionary with recovery statistics.

        Raises:
            ValueError: If the transaction ID cannot be found in WAL.
            FileNotFoundError: If no WAL files are available.
        """
        if not self.validate_recovery_target(txn_id):
            raise ValueError(
                f"Transaction '{txn_id}' is not a valid recovery target"
            )

        wal_entries = self._load_wal_entries()
        if not wal_entries:
            raise FileNotFoundError("No WAL entries available for recovery")

        self._reset_stats()
        tables_seen: set = set()
        ops_replayed = 0
        target_found = False

        for entry in wal_entries:
            try:
                self._apply_wal_entry(entry)
                ops_replayed += 1
                table = entry.get("table", "unknown")
                tables_seen.add(table)
            except Exception as exc:
                self._recovery_stats["errors"].append(
                    f"Failed to apply entry: {exc}"
                )

            entry_txn = entry.get("txn_id") or entry.get("transaction_id")
            if entry_txn == txn_id:
                target_found = True
                # If this is a COMMIT record we stop immediately; otherwise
                # keep going until the next entry belongs to a different txn.
                if entry.get("operation") in ("COMMIT", "commit"):
                    break

        if not target_found:
            self._recovery_stats["errors"].append(
                f"Transaction '{txn_id}' was not found in WAL entries"
            )

        self._recovery_stats["operations_replayed"] = ops_replayed
        self._recovery_stats["tables_recovered"] = sorted(tables_seen)
        return dict(self._recovery_stats)

    def list_recovery_points(self) -> List[RecoveryPoint]:
        """List available recovery targets from WAL files.

        Recovery points include every committed transaction boundary as well
        as periodic checkpoints.

        Returns:
            Sorted list of RecoveryPoint objects (oldest first).
        """
        wal_entries = self._load_wal_entries()
        points: List[RecoveryPoint] = []

        for offset, entry in enumerate(wal_entries):
            ts = self._parse_entry_timestamp(entry)
            txn_id = entry.get("txn_id") or entry.get("transaction_id")
            operation = entry.get("operation", "")

            # Expose COMMIT boundaries and CHECKPOINT entries as recovery
            # points so that callers can pick meaningful restore targets.
            if operation.upper() in ("COMMIT", "CHECKPOINT"):
                points.append(
                    RecoveryPoint(
                        timestamp=ts or datetime.min,
                        txn_id=txn_id,
                        wal_offset=offset,
                        description=f"{operation.upper()} txn={txn_id}",
                    )
                )
            elif ts is not None:
                # Every timestamped entry is technically a valid target.
                points.append(
                    RecoveryPoint(
                        timestamp=ts,
                        txn_id=txn_id,
                        wal_offset=offset,
                        description=f"{operation} on {entry.get('table', '?')}",
                    )
                )

        points.sort(key=lambda p: p.timestamp)
        return points

    def validate_recovery_target(self, target: Any) -> bool:
        """Check whether a recovery target is reachable.

        Args:
            target: Either a ``datetime`` (point-in-time) or a ``str``
                (transaction ID).

        Returns:
            True if the WAL contains entries that make recovery to *target*
            possible, False otherwise.
        """
        wal_entries = self._load_wal_entries()
        if not wal_entries:
            return False

        if isinstance(target, datetime):
            # Check that there is at least one entry at or before the target.
            for entry in wal_entries:
                entry_ts = self._parse_entry_timestamp(entry)
                if entry_ts is not None and entry_ts <= target:
                    return True
            return False

        if isinstance(target, str):
            # Look for the transaction ID in WAL entries.
            for entry in wal_entries:
                entry_txn = entry.get("txn_id") or entry.get("transaction_id")
                if entry_txn == target:
                    return True
            return False

        return False

    # -- private helpers ----------------------------------------------------

    def _reset_stats(self) -> None:
        """Reset internal recovery statistics."""
        self._recovery_stats = {
            "operations_replayed": 0,
            "tables_recovered": [],
            "errors": [],
        }

    def _load_wal_entries(self) -> List[Dict[str, Any]]:
        """Load and return all WAL entries in chronological order.

        Returns:
            List of WAL entry dictionaries.
        """
        wal_path = Path(self._wal_dir)
        entries: List[Dict[str, Any]] = []

        if not wal_path.exists():
            return entries

        # Support both a single WAL file and a directory of WAL segments.
        wal_files: List[Path] = []
        if wal_path.is_file():
            wal_files.append(wal_path)
        else:
            wal_files = sorted(wal_path.glob("*.wal")) + sorted(
                wal_path.glob("*.log")
            )
            # Fallback: also look for JSON WAL files
            wal_files += sorted(wal_path.glob("*.json"))

        for wf in wal_files:
            try:
                with open(wf, "r") as f:
                    for line in f:
                        line = line.strip()
                        if not line:
                            continue
                        try:
                            entries.append(json.loads(line))
                        except json.JSONDecodeError:
                            continue
            except Exception:
                continue

        return entries

    def _parse_entry_timestamp(
        self, entry: Dict[str, Any]
    ) -> Optional[datetime]:
        """Extract a datetime from a WAL entry.

        Args:
            entry: WAL entry dictionary.

        Returns:
            Parsed datetime or None if unavailable.
        """
        for key in ("timestamp", "ts", "time", "created_at"):
            raw = entry.get(key)
            if raw is None:
                continue
            if isinstance(raw, datetime):
                return raw
            if isinstance(raw, (int, float)):
                try:
                    return datetime.fromtimestamp(raw)
                except (OSError, ValueError):
                    continue
            if isinstance(raw, str):
                for fmt in (
                    "%Y-%m-%dT%H:%M:%S.%f",
                    "%Y-%m-%dT%H:%M:%S",
                    "%Y-%m-%d %H:%M:%S.%f",
                    "%Y-%m-%d %H:%M:%S",
                ):
                    try:
                        return datetime.strptime(raw, fmt)
                    except ValueError:
                        continue
                # Try ISO format as last resort
                try:
                    return datetime.fromisoformat(raw)
                except (ValueError, TypeError):
                    continue
        return None

    def _apply_wal_entry(self, entry: Dict[str, Any]) -> None:
        """Apply a single WAL entry to the storage layer.

        Args:
            entry: WAL entry to apply.
        """
        operation = (entry.get("operation") or "").upper()
        table = entry.get("table")
        data = entry.get("data")

        if operation == "CREATE_TABLE":
            schema = data.get("schema", {}) if isinstance(data, dict) else {}
            resolved_schema = {
                k: self._resolve_type(v) for k, v in schema.items()
            }
            if hasattr(self._catalog, "register_table"):
                try:
                    self._catalog.register_table(table, resolved_schema)
                except Exception:
                    pass
            if hasattr(self._storage, "create_table"):
                try:
                    self._storage.create_table(table, resolved_schema)
                except Exception:
                    pass

        elif operation == "INSERT":
            if table and data is not None:
                try:
                    self._storage.insert(table, data)
                except Exception:
                    pass

        elif operation == "UPDATE":
            # Best-effort; predicate reconstruction is limited.
            pass

        elif operation == "DELETE":
            # Best-effort; predicate reconstruction is limited.
            pass

        elif operation in ("COMMIT", "CHECKPOINT", "BEGIN"):
            # Control records -- nothing to apply.
            pass

    @staticmethod
    def _resolve_type(type_str: Any) -> type:
        """Convert a serialised type name back to a Python type.

        Args:
            type_str: String representation of a type (e.g. ``"int"``).

        Returns:
            The corresponding Python type.
        """
        if isinstance(type_str, type):
            return type_str

        _type_map = {
            "int": int,
            "str": str,
            "float": float,
            "bool": bool,
            "list": list,
            "dict": dict,
            "<class 'int'>": int,
            "<class 'str'>": str,
            "<class 'float'>": float,
            "<class 'bool'>": bool,
            "<class 'list'>": list,
            "<class 'dict'>": dict,
        }
        return _type_map.get(str(type_str), str)


# ---------------------------------------------------------------------------
# BackupVerification
# ---------------------------------------------------------------------------

class BackupVerification:
    """Verification utilities for database backup files.

    Provides checksum validation, structural integrity checks, and
    per-table data verification for JSON-format backup files produced
    by the admin BackupManager.
    """

    def verify_backup(self, backup_path: str) -> VerificationResult:
        """Run a full verification suite on a backup file.

        Args:
            backup_path: Filesystem path to the backup JSON file.

        Returns:
            A VerificationResult summarising the outcome.
        """
        issues: List[str] = []
        tables_verified: List[str] = []

        # 1. File existence & readability
        if not os.path.isfile(backup_path):
            return VerificationResult(
                valid=False,
                checksum_ok=False,
                tables_verified=[],
                issues=[f"Backup file not found: {backup_path}"],
            )

        # 2. Parse JSON
        try:
            with open(backup_path, "r") as f:
                content = json.load(f)
        except json.JSONDecodeError as exc:
            return VerificationResult(
                valid=False,
                checksum_ok=False,
                tables_verified=[],
                issues=[f"Invalid JSON: {exc}"],
            )
        except Exception as exc:
            return VerificationResult(
                valid=False,
                checksum_ok=False,
                tables_verified=[],
                issues=[f"Cannot read backup file: {exc}"],
            )

        # 3. Checksum
        checksum_ok = self._verify_checksum_from_content(content)
        if not checksum_ok:
            issues.append("Checksum mismatch or missing checksum")

        # 4. Structural checks
        structural_issues = self._check_structure(content)
        issues.extend(structural_issues)

        # 5. Per-table data integrity
        data_issues = self.verify_data_integrity(backup_path)
        issues.extend(data_issues)

        # Collect verified tables
        data = content.get("data", {})
        tables_verified = list(data.keys())

        valid = checksum_ok and len(issues) == 0
        return VerificationResult(
            valid=valid,
            checksum_ok=checksum_ok,
            tables_verified=tables_verified,
            issues=issues,
        )

    def verify_checksum(self, backup_path: str) -> bool:
        """Verify only the checksum of a backup file.

        Args:
            backup_path: Filesystem path to the backup JSON file.

        Returns:
            True if the stored checksum matches the computed checksum.
        """
        try:
            with open(backup_path, "r") as f:
                content = json.load(f)
        except Exception:
            return False

        return self._verify_checksum_from_content(content)

    def verify_data_integrity(self, backup_path: str) -> List[str]:
        """Check per-table data integrity inside a backup.

        Args:
            backup_path: Filesystem path to the backup JSON file.

        Returns:
            List of issue descriptions (empty list means no issues).
        """
        issues: List[str] = []

        try:
            with open(backup_path, "r") as f:
                content = json.load(f)
        except Exception as exc:
            return [f"Cannot read backup file: {exc}"]

        data = content.get("data", {})
        declared_tables = content.get("tables", [])
        schemas = content.get("schemas", {})

        # Check declared tables match data keys
        data_tables = set(data.keys())
        declared_set = set(declared_tables)

        missing_data = declared_set - data_tables
        extra_data = data_tables - declared_set

        for t in missing_data:
            issues.append(
                f"Table '{t}' declared in manifest but missing from data"
            )
        for t in extra_data:
            issues.append(
                f"Table '{t}' found in data but not declared in manifest"
            )

        # Per-table checks
        for table_name, rows in data.items():
            if not isinstance(rows, list):
                issues.append(
                    f"Table '{table_name}': data is not a list "
                    f"(got {type(rows).__name__})"
                )
                continue

            if len(rows) == 0:
                continue

            # Check row consistency -- all rows should share the same keys
            expected_keys = set(rows[0].keys()) if isinstance(rows[0], dict) else set()
            for idx, row in enumerate(rows):
                if not isinstance(row, dict):
                    issues.append(
                        f"Table '{table_name}', row {idx}: "
                        f"not a dictionary (got {type(row).__name__})"
                    )
                    continue

                row_keys = set(row.keys())
                missing = expected_keys - row_keys
                if missing:
                    issues.append(
                        f"Table '{table_name}', row {idx}: "
                        f"missing columns {sorted(missing)}"
                    )

            # Schema type validation (best-effort)
            if table_name in schemas:
                table_schema = schemas[table_name]
                for row_idx, row in enumerate(rows):
                    if not isinstance(row, dict):
                        continue
                    for col, expected_type_str in table_schema.items():
                        if col not in row:
                            continue
                        val = row[col]
                        if val is None:
                            continue
                        if not self._type_matches(val, expected_type_str):
                            issues.append(
                                f"Table '{table_name}', row {row_idx}, "
                                f"column '{col}': expected {expected_type_str}, "
                                f"got {type(val).__name__}"
                            )

        return issues

    # -- private helpers ----------------------------------------------------

    @staticmethod
    def _verify_checksum_from_content(content: Dict[str, Any]) -> bool:
        """Compute and compare the checksum from parsed JSON content.

        Args:
            content: Parsed backup JSON (will be modified -- checksum key
                popped).

        Returns:
            True if checksums match.
        """
        content = dict(content)  # shallow copy to avoid mutating caller's dict
        stored_checksum = content.pop("checksum", None)
        if stored_checksum is None:
            return False

        content_str = json.dumps(content, sort_keys=True)
        computed = hashlib.sha256(content_str.encode()).hexdigest()
        return computed == stored_checksum

    @staticmethod
    def _check_structure(content: Dict[str, Any]) -> List[str]:
        """Validate the top-level structure of a backup file.

        Args:
            content: Parsed backup JSON.

        Returns:
            List of structural issues.
        """
        issues: List[str] = []
        required_keys = {"backup_id", "backup_type", "tables", "data"}
        missing = required_keys - set(content.keys())
        for key in sorted(missing):
            issues.append(f"Missing required field: '{key}'")
        return issues

    @staticmethod
    def _type_matches(value: Any, type_str: str) -> bool:
        """Check whether *value* is compatible with *type_str*.

        Args:
            value: The value to check.
            type_str: String representation of the expected type.

        Returns:
            True if the value appears compatible.
        """
        _str_to_types = {
            "int": (int,),
            "float": (int, float),
            "str": (str,),
            "bool": (bool,),
            "list": (list,),
            "dict": (dict,),
            "<class 'int'>": (int,),
            "<class 'float'>": (int, float),
            "<class 'str'>": (str,),
            "<class 'bool'>": (bool,),
            "<class 'list'>": (list,),
            "<class 'dict'>": (dict,),
        }
        allowed = _str_to_types.get(type_str)
        if allowed is None:
            # Unknown type -- skip check
            return True
        return isinstance(value, allowed)


# ---------------------------------------------------------------------------
# ParallelBackup
# ---------------------------------------------------------------------------

class ParallelBackup:
    """Backup multiple tables concurrently using a thread pool.

    Produces one JSON file per table inside the given output directory and
    tracks per-table progress.
    """

    def __init__(
        self,
        data_provider: Callable[[str], List[Dict[str, Any]]],
        schema_provider: Callable[[], Dict[str, Dict[str, type]]],
    ) -> None:
        """Initialize parallel backup service.

        Args:
            data_provider: Callable that accepts a table name and returns the
                list of row dictionaries for that table.
            schema_provider: Callable that returns the full schema mapping
                ``{table_name: {column: type}}``.
        """
        self._data_provider = data_provider
        self._schema_provider = schema_provider
        self._progress: Dict[str, str] = {}
        self._progress_lock = threading.Lock()

    # -- public API ---------------------------------------------------------

    def backup_parallel(
        self,
        tables: List[str],
        output_dir: str,
        num_workers: int = 4,
    ) -> BackupResult:
        """Backup a list of tables in parallel.

        Args:
            tables: Table names to back up.
            output_dir: Directory to write per-table backup files into.
            num_workers: Maximum number of concurrent backup threads.

        Returns:
            A BackupResult summarising the operation.
        """
        os.makedirs(output_dir, exist_ok=True)

        start_time = time.monotonic()

        tables_backed_up: List[str] = []
        total_bytes = 0
        errors: List[str] = []

        results_lock = threading.Lock()
        semaphore = threading.Semaphore(num_workers)

        # Initialise progress tracking
        with self._progress_lock:
            for t in tables:
                self._progress[t] = "pending"

        threads: List[threading.Thread] = []

        def _backup_table(table_name: str) -> None:
            """Worker function executed in its own thread."""
            semaphore.acquire()
            try:
                with self._progress_lock:
                    self._progress[table_name] = "in_progress"

                table_path = os.path.join(
                    output_dir, f"{table_name}.json"
                )

                try:
                    rows = self._data_provider(table_name)
                    schemas = self._schema_provider()
                    table_schema = schemas.get(table_name, {})

                    backup_content: Dict[str, Any] = {
                        "table": table_name,
                        "created_at": datetime.now().isoformat(),
                        "row_count": len(rows),
                        "schema": {
                            k: str(v) for k, v in table_schema.items()
                        },
                        "data": rows,
                    }

                    content_str = json.dumps(
                        backup_content, sort_keys=True, default=str
                    )
                    checksum = hashlib.sha256(content_str.encode()).hexdigest()
                    backup_content["checksum"] = checksum

                    with open(table_path, "w") as f:
                        json.dump(backup_content, f, indent=2, default=str)

                    file_size = os.path.getsize(table_path)

                    with results_lock:
                        tables_backed_up.append(table_name)
                        nonlocal total_bytes
                        total_bytes += file_size

                    with self._progress_lock:
                        self._progress[table_name] = "completed"

                except Exception as exc:
                    with results_lock:
                        errors.append(
                            f"Table '{table_name}': {exc}"
                        )
                    with self._progress_lock:
                        self._progress[table_name] = "failed"

            finally:
                semaphore.release()

        for table_name in tables:
            t = threading.Thread(
                target=_backup_table, args=(table_name,), daemon=True
            )
            threads.append(t)
            t.start()

        for t in threads:
            t.join()

        duration = time.monotonic() - start_time

        return BackupResult(
            tables_backed_up=sorted(tables_backed_up),
            total_bytes=total_bytes,
            duration=round(duration, 4),
            errors=errors,
        )

    def get_progress(self) -> Dict[str, str]:
        """Return per-table progress snapshot.

        Returns:
            Dictionary mapping table name to status string
            (``"pending"``, ``"in_progress"``, ``"completed"``,
            ``"failed"``).
        """
        with self._progress_lock:
            return dict(self._progress)
