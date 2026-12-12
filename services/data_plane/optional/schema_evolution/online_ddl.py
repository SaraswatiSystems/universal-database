"""Online DDL (Data Definition Language) service for non-blocking schema changes.

Provides online schema change operations that allow reads to continue
while schema modifications are applied. Supports concurrent index creation,
column additions/removals/renames, and schema version tracking.
"""

import threading
import time
import uuid
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Dict, List, Optional

from services.data_plane.core.catalog.local import InProcessCatalogService
from services.data_plane.core.index.local import InProcessIndexService
from services.data_plane.core.storage.local import InProcessStorageService


class DDLOperationStatus(Enum):
    """Status of a DDL operation."""
    PENDING = "PENDING"
    IN_PROGRESS = "IN_PROGRESS"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
    ROLLED_BACK = "ROLLED_BACK"


class DDLOperationType(Enum):
    """Type of DDL operation."""
    ADD_COLUMN = "ADD_COLUMN"
    DROP_COLUMN = "DROP_COLUMN"
    RENAME_COLUMN = "RENAME_COLUMN"
    CREATE_INDEX = "CREATE_INDEX"
    DROP_INDEX = "DROP_INDEX"


@dataclass
class DDLOperation:
    """Tracks the state of an online DDL operation.

    Attributes:
        operation_id: Unique identifier for this operation.
        operation_type: The kind of DDL change being applied.
        table: Target table name.
        status: Current execution status.
        started_at: Unix timestamp when execution began.
        completed_at: Unix timestamp when execution finished.
        progress_pct: Completion percentage (0.0 to 100.0).
        error: Error message if the operation failed.
        details: Additional operation-specific metadata.
    """
    operation_id: str
    operation_type: DDLOperationType
    table: str
    status: DDLOperationStatus = DDLOperationStatus.PENDING
    started_at: Optional[float] = None
    completed_at: Optional[float] = None
    progress_pct: float = 0.0
    error: Optional[str] = None
    details: Dict[str, Any] = field(default_factory=dict)


class BackgroundIndexBuilder:
    """Builds an index in the background without holding a full table write lock.

    Reads records in configurable batches, inserting index entries progressively.
    Callers can monitor progress or cancel the build at any time.

    Args:
        storage: The storage service to read records from.
        index_service: The index service to populate.
        table: Target table name.
        index_name: Name of the index being built.
        keys: Column names the index covers.
        index_type: Type of index (``'hash'`` or ``'btree'``).
        batch_size: Number of records to process per batch.
    """

    def __init__(
        self,
        storage: InProcessStorageService,
        index_service: InProcessIndexService,
        table: str,
        index_name: str,
        keys: List[str],
        index_type: str = 'hash',
        batch_size: int = 100,
    ) -> None:
        self._storage = storage
        self._index_service = index_service
        self._table = table
        self._index_name = index_name
        self._keys = keys
        self._index_type = index_type
        self._batch_size = batch_size

        self._cancelled = threading.Event()
        self._progress_pct: float = 0.0
        self._records_processed: int = 0
        self._total_records: int = 0
        self._error: Optional[str] = None
        self._completed = threading.Event()
        self._lock = threading.Lock()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    @property
    def progress_pct(self) -> float:
        """Return current build progress as a percentage."""
        with self._lock:
            return self._progress_pct

    @property
    def records_processed(self) -> int:
        """Return number of records indexed so far."""
        with self._lock:
            return self._records_processed

    @property
    def total_records(self) -> int:
        """Return total records to be indexed."""
        with self._lock:
            return self._total_records

    @property
    def error(self) -> Optional[str]:
        """Return the error message if the build failed."""
        with self._lock:
            return self._error

    @property
    def is_completed(self) -> bool:
        """Return True if the build has finished (successfully or not)."""
        return self._completed.is_set()

    @property
    def is_cancelled(self) -> bool:
        """Return True if cancellation was requested."""
        return self._cancelled.is_set()

    def cancel(self) -> None:
        """Request cancellation of the background build."""
        self._cancelled.set()

    def wait(self, timeout: Optional[float] = None) -> bool:
        """Block until the build completes.

        Args:
            timeout: Maximum seconds to wait. ``None`` means wait forever.

        Returns:
            ``True`` if the build completed within the timeout, ``False`` otherwise.
        """
        return self._completed.wait(timeout=timeout)

    def build(self) -> bool:
        """Execute the index build synchronously.

        Reads all existing records from the table in batches and inserts
        them into the newly-created index structure. The table is *not*
        write-locked during this process; only short per-batch read locks
        are acquired.

        Returns:
            ``True`` if the build completed successfully, ``False`` if it
            was cancelled or encountered an error.
        """
        try:
            # Snapshot the current rows with a short read lock.
            records = self._storage.read(self._table)
            with self._lock:
                self._total_records = len(records)

            if self._total_records == 0:
                with self._lock:
                    self._progress_pct = 100.0
                self._completed.set()
                return True

            # Process records in batches.
            for batch_start in range(0, self._total_records, self._batch_size):
                if self._cancelled.is_set():
                    with self._lock:
                        self._error = "Build cancelled by user"
                    self._completed.set()
                    return False

                batch_end = min(batch_start + self._batch_size, self._total_records)
                batch = records[batch_start:batch_end]

                for record in batch:
                    self._index_service.insert(self._table, record)

                with self._lock:
                    self._records_processed = batch_end
                    self._progress_pct = (batch_end / self._total_records) * 100.0

            self._completed.set()
            return True

        except Exception as exc:
            with self._lock:
                self._error = str(exc)
            self._completed.set()
            return False

    def build_async(self) -> threading.Thread:
        """Start the index build on a background thread.

        Returns:
            The ``Thread`` running the build. Call ``.wait()`` or
            ``.join()`` on the thread to block until completion.
        """
        thread = threading.Thread(
            target=self.build,
            name=f"idx-build-{self._table}-{self._index_name}",
            daemon=True,
        )
        thread.start()
        return thread


class OnlineDDLService:
    """Service for performing online (non-blocking) DDL operations.

    All schema changes are applied without blocking concurrent reads.
    Each table maintains a schema version number that is incremented
    on every structural change.

    Args:
        storage: Storage service instance.
        catalog: Catalog service instance.
        index_service: Index service instance.
    """

    def __init__(
        self,
        storage: InProcessStorageService,
        catalog: InProcessCatalogService,
        index_service: InProcessIndexService,
    ) -> None:
        self._storage = storage
        self._catalog = catalog
        self._index_service = index_service

        self._operations: Dict[str, DDLOperation] = {}
        self._schema_versions: Dict[str, int] = {}
        self._lock = threading.RLock()

    # ------------------------------------------------------------------
    # Schema version tracking
    # ------------------------------------------------------------------

    def get_schema_version(self, table: str) -> int:
        """Return the current schema version number for a table.

        Args:
            table: Table name.

        Returns:
            The version number (starts at 0 for new tables).
        """
        with self._lock:
            return self._schema_versions.get(table, 0)

    def _bump_schema_version(self, table: str) -> int:
        """Increment and return the new schema version.

        Args:
            table: Table name.

        Returns:
            The new version number.
        """
        with self._lock:
            current = self._schema_versions.get(table, 0)
            new_version = current + 1
            self._schema_versions[table] = new_version
            return new_version

    # ------------------------------------------------------------------
    # Operation tracking helpers
    # ------------------------------------------------------------------

    def get_operation(self, operation_id: str) -> Optional[DDLOperation]:
        """Retrieve a DDL operation by its ID.

        Args:
            operation_id: Unique operation identifier.

        Returns:
            The ``DDLOperation`` or ``None`` if not found.
        """
        with self._lock:
            return self._operations.get(operation_id)

    def list_operations(self, table: Optional[str] = None) -> List[DDLOperation]:
        """List DDL operations, optionally filtered by table.

        Args:
            table: If provided, only return operations for this table.

        Returns:
            List of ``DDLOperation`` instances.
        """
        with self._lock:
            ops = list(self._operations.values())
            if table is not None:
                ops = [o for o in ops if o.table == table]
            return ops

    def _create_operation(
        self,
        op_type: DDLOperationType,
        table: str,
        details: Optional[Dict[str, Any]] = None,
    ) -> DDLOperation:
        """Create and register a new DDL operation tracker.

        Args:
            op_type: The DDL operation type.
            table: Target table.
            details: Extra metadata.

        Returns:
            The newly created ``DDLOperation``.
        """
        op = DDLOperation(
            operation_id=str(uuid.uuid4()),
            operation_type=op_type,
            table=table,
            details=details or {},
        )
        with self._lock:
            self._operations[op.operation_id] = op
        return op

    def _mark_in_progress(self, op: DDLOperation) -> None:
        """Transition an operation to IN_PROGRESS."""
        op.status = DDLOperationStatus.IN_PROGRESS
        op.started_at = time.time()

    def _mark_completed(self, op: DDLOperation) -> None:
        """Transition an operation to COMPLETED."""
        op.status = DDLOperationStatus.COMPLETED
        op.completed_at = time.time()
        op.progress_pct = 100.0

    def _mark_failed(self, op: DDLOperation, error: str) -> None:
        """Transition an operation to FAILED."""
        op.status = DDLOperationStatus.FAILED
        op.completed_at = time.time()
        op.error = error

    # ------------------------------------------------------------------
    # Column operations
    # ------------------------------------------------------------------

    def alter_table_add_column(
        self,
        table: str,
        column_name: str,
        column_type: type,
        default: Any = None,
        concurrent: bool = True,
    ) -> DDLOperation:
        """Add a column to a table without blocking reads.

        Existing rows are back-filled with ``default``. If ``concurrent``
        is ``True`` the back-fill happens in small batches so that
        readers are not starved.

        Args:
            table: Table name.
            column_name: New column name.
            column_type: Python type for the new column.
            default: Default value for existing rows.
            concurrent: When ``True``, minimise lock contention.

        Returns:
            A ``DDLOperation`` tracking the change.

        Raises:
            KeyError: If the table does not exist.
            ValueError: If the column already exists.
        """
        op = self._create_operation(
            DDLOperationType.ADD_COLUMN,
            table,
            details={"column_name": column_name, "column_type": str(column_type), "default": default},
        )
        self._mark_in_progress(op)

        try:
            # Validate
            schema = self._catalog.get_schema(table)
            if column_name in schema:
                raise ValueError(f"Column '{column_name}' already exists in table '{table}'")

            # Snapshot original schema for rollback support.
            op.details["_original_schema"] = dict(schema)

            # 1. Update the catalog schema (short lock).
            schema[column_name] = column_type
            self._catalog.update_schema(table, schema)

            # 2. Back-fill existing rows.
            if concurrent:
                self._backfill_column_concurrent(table, column_name, default)
            else:
                self._backfill_column(table, column_name, default)

            self._bump_schema_version(table)
            self._mark_completed(op)

        except Exception as exc:
            self._mark_failed(op, str(exc))
            raise

        return op

    def alter_table_drop_column(
        self,
        table: str,
        column_name: str,
        concurrent: bool = True,
    ) -> DDLOperation:
        """Drop a column from a table without blocking reads.

        Args:
            table: Table name.
            column_name: Column to remove.
            concurrent: When ``True``, minimise lock contention.

        Returns:
            A ``DDLOperation`` tracking the change.

        Raises:
            KeyError: If the table or column does not exist.
        """
        op = self._create_operation(
            DDLOperationType.DROP_COLUMN,
            table,
            details={"column_name": column_name},
        )
        self._mark_in_progress(op)

        try:
            schema = self._catalog.get_schema(table)
            if column_name not in schema:
                raise KeyError(f"Column '{column_name}' not found in table '{table}'")

            # Snapshot original schema and dropped column values for rollback.
            op.details["_original_schema"] = dict(schema)
            op.details["_dropped_column_type"] = schema[column_name]
            # Capture the column values from every row so we can restore them.
            lock = self._storage._get_table_lock(table)
            lock.acquire_read()
            try:
                rows = self._storage._tables[table]["rows"]
                op.details["_dropped_column_values"] = [
                    row.get(column_name) for row in rows
                ]
            finally:
                lock.release_read()

            # 1. Remove from catalog schema.
            del schema[column_name]
            self._catalog.update_schema(table, schema)

            # 2. Strip column from existing rows.
            if concurrent:
                self._strip_column_concurrent(table, column_name)
            else:
                self._strip_column(table, column_name)

            self._bump_schema_version(table)
            self._mark_completed(op)

        except Exception as exc:
            self._mark_failed(op, str(exc))
            raise

        return op

    def alter_table_rename_column(
        self,
        table: str,
        old_name: str,
        new_name: str,
        concurrent: bool = True,
    ) -> DDLOperation:
        """Rename a column without blocking reads.

        Args:
            table: Table name.
            old_name: Current column name.
            new_name: Desired column name.
            concurrent: When ``True``, minimise lock contention.

        Returns:
            A ``DDLOperation`` tracking the change.

        Raises:
            KeyError: If the table or old column does not exist.
            ValueError: If the new column name is already in use.
        """
        op = self._create_operation(
            DDLOperationType.RENAME_COLUMN,
            table,
            details={"old_name": old_name, "new_name": new_name},
        )
        self._mark_in_progress(op)

        try:
            schema = self._catalog.get_schema(table)
            if old_name not in schema:
                raise KeyError(f"Column '{old_name}' not found in table '{table}'")
            if new_name in schema:
                raise ValueError(f"Column '{new_name}' already exists in table '{table}'")

            # Snapshot original schema for rollback support.
            op.details["_original_schema"] = dict(schema)

            # 1. Update the catalog schema.
            col_type = schema.pop(old_name)
            schema[new_name] = col_type
            self._catalog.update_schema(table, schema)

            # 2. Rename in existing rows.
            if concurrent:
                self._rename_column_concurrent(table, old_name, new_name)
            else:
                self._rename_column(table, old_name, new_name)

            self._bump_schema_version(table)
            self._mark_completed(op)

        except Exception as exc:
            self._mark_failed(op, str(exc))
            raise

        return op

    # ------------------------------------------------------------------
    # Index operations
    # ------------------------------------------------------------------

    def create_index_concurrently(
        self,
        table: str,
        index_name: str,
        keys: List[str],
        index_type: str = 'hash',
        batch_size: int = 100,
    ) -> DDLOperation:
        """Create an index without holding a write lock on the table.

        A ``BackgroundIndexBuilder`` is used to populate the index from
        existing rows in batches. New writes that occur *after* the
        index metadata is registered will be indexed normally by the
        index service's ``insert`` hook.

        Args:
            table: Table name.
            index_name: Name for the new index.
            keys: Column(s) to index.
            index_type: ``'hash'`` or ``'btree'``.
            batch_size: Records per background batch.

        Returns:
            A ``DDLOperation`` tracking the build. The operation's
            ``details`` dict contains a ``'builder'`` key with the
            ``BackgroundIndexBuilder`` instance.

        Raises:
            KeyError: If the table does not exist in the catalog.
            ValueError: If the index already exists.
        """
        # Verify table exists.
        if not self._catalog.table_exists(table):
            raise KeyError(f"Table '{table}' does not exist")

        op = self._create_operation(
            DDLOperationType.CREATE_INDEX,
            table,
            details={"index_name": index_name, "keys": keys, "index_type": index_type},
        )
        self._mark_in_progress(op)

        try:
            # 1. Register the (empty) index structure.
            self._index_service.create_index(table, index_name, keys, index_type)

            # 2. Build the index in the background.
            builder = BackgroundIndexBuilder(
                storage=self._storage,
                index_service=self._index_service,
                table=table,
                index_name=index_name,
                keys=keys,
                index_type=index_type,
                batch_size=batch_size,
            )
            op.details['builder'] = builder

            thread = builder.build_async()
            # Wait for completion (non-blocking DDL from the table's
            # perspective -- the builder only takes short read locks).
            thread.join()

            if builder.error and not builder.is_cancelled:
                raise RuntimeError(f"Index build failed: {builder.error}")

            if builder.is_cancelled:
                # Clean up the empty index shell on cancellation.
                try:
                    self._index_service.drop_index(table, index_name)
                except Exception:
                    pass
                op.status = DDLOperationStatus.CANCELLED
                op.completed_at = time.time()
                op.error = "Cancelled"
            else:
                op.progress_pct = builder.progress_pct
                self._bump_schema_version(table)
                self._mark_completed(op)

        except Exception as exc:
            self._mark_failed(op, str(exc))
            raise

        return op

    def drop_index_concurrently(
        self,
        table: str,
        index_name: str,
    ) -> DDLOperation:
        """Drop an index without blocking reads.

        The index metadata and data structures are removed atomically
        via the index service. Reads that were already using the index
        will still complete, but new queries will no longer see it.

        Args:
            table: Table name.
            index_name: Index to drop.

        Returns:
            A ``DDLOperation`` tracking the change.

        Raises:
            KeyError: If the table or index does not exist.
        """
        op = self._create_operation(
            DDLOperationType.DROP_INDEX,
            table,
            details={"index_name": index_name},
        )
        self._mark_in_progress(op)

        try:
            self._index_service.drop_index(table, index_name)
            self._bump_schema_version(table)
            self._mark_completed(op)

        except Exception as exc:
            self._mark_failed(op, str(exc))
            raise

        return op

    # ------------------------------------------------------------------
    # Schema rollback
    # ------------------------------------------------------------------

    def rollback_ddl(self, operation_id: str) -> DDLOperation:
        """Reverse a previously completed DDL operation.

        Uses the original state stored in the operation's ``details`` to
        undo the change.  Only column-level operations (ADD_COLUMN,
        DROP_COLUMN, RENAME_COLUMN) that completed successfully can be
        rolled back.

        Args:
            operation_id: ID of the DDL operation to reverse.

        Returns:
            The same ``DDLOperation`` with its status set to
            ``ROLLED_BACK``.

        Raises:
            KeyError: If the operation ID is not found.
            ValueError: If the operation cannot be rolled back (e.g.
                it was not COMPLETED, or it is an unsupported type).
        """
        with self._lock:
            op = self._operations.get(operation_id)
            if op is None:
                raise KeyError(f"Unknown operation: {operation_id}")
            if op.status != DDLOperationStatus.COMPLETED:
                raise ValueError(
                    f"Cannot rollback operation {operation_id} "
                    f"with status {op.status.value}; only COMPLETED "
                    f"operations can be rolled back"
                )

        table = op.table
        op_type = op.operation_type

        if op_type == DDLOperationType.ADD_COLUMN:
            # Reverse of ADD_COLUMN -> drop that column.
            column_name = op.details["column_name"]
            original_schema = op.details.get("_original_schema")

            # Strip the column from all rows.
            self._strip_column(table, column_name)

            # Restore the original schema (without the added column).
            if original_schema is not None:
                self._catalog.update_schema(table, original_schema)
            else:
                # Fallback: just remove the column from current schema.
                schema = self._catalog.get_schema(table)
                schema.pop(column_name, None)
                self._catalog.update_schema(table, schema)

        elif op_type == DDLOperationType.DROP_COLUMN:
            # Reverse of DROP_COLUMN -> re-add the column with old values.
            column_name = op.details["column_name"]
            original_schema = op.details.get("_original_schema")
            dropped_values = op.details.get("_dropped_column_values", [])
            dropped_type = op.details.get("_dropped_column_type")

            # Restore the original schema (with the dropped column).
            if original_schema is not None:
                self._catalog.update_schema(table, original_schema)
            elif dropped_type is not None:
                schema = self._catalog.get_schema(table)
                schema[column_name] = dropped_type
                self._catalog.update_schema(table, schema)

            # Restore column values in existing rows.
            lock = self._storage._get_table_lock(table)
            lock.acquire_write()
            try:
                rows = self._storage._tables[table]["rows"]
                for i, row in enumerate(rows):
                    if i < len(dropped_values):
                        row[column_name] = dropped_values[i]
                    else:
                        row[column_name] = None
            finally:
                self._note_rows_mutated(table)   # rows changed in place: eq cache
                lock.release_write()

        elif op_type == DDLOperationType.RENAME_COLUMN:
            # Reverse of RENAME_COLUMN -> rename back.
            old_name = op.details["old_name"]
            new_name = op.details["new_name"]
            original_schema = op.details.get("_original_schema")

            # Rename the column data back in all rows.
            self._rename_column(table, new_name, old_name)

            # Restore the original schema.
            if original_schema is not None:
                self._catalog.update_schema(table, original_schema)
            else:
                schema = self._catalog.get_schema(table)
                col_type = schema.pop(new_name)
                schema[old_name] = col_type
                self._catalog.update_schema(table, schema)

        else:
            raise ValueError(
                f"Rollback not supported for operation type {op_type.value}"
            )

        self._bump_schema_version(table)
        op.status = DDLOperationStatus.ROLLED_BACK
        return op

    # ------------------------------------------------------------------
    # Internal helpers -- row-level back-fill / strip / rename
    # ------------------------------------------------------------------

    def _note_rows_mutated(self, table: str) -> None:
        """Tell storage its row dicts were changed in place (IFR-STORAGE-RID):
        the in-memory point-index cache must not survive this."""
        hook = getattr(self._storage, 'note_rows_mutated', None)
        if callable(hook):
            hook(table)

    def _backfill_column(self, table: str, column_name: str, default: Any) -> None:
        """Back-fill a new column into all existing rows (single-pass, write-locked)."""
        lock = self._storage._get_table_lock(table)
        lock.acquire_write()
        try:
            rows = self._storage._tables[table]["rows"]
            for row in rows:
                if column_name not in row:
                    row[column_name] = default
        finally:
            self._note_rows_mutated(table)   # rows changed in place: eq cache
            lock.release_write()

    def _backfill_column_concurrent(
        self, table: str, column_name: str, default: Any, batch_size: int = 100
    ) -> None:
        """Back-fill a new column in batches to reduce lock contention.

        Each batch acquires and releases the write lock independently so
        that concurrent readers are not starved.
        """
        lock = self._storage._get_table_lock(table)

        # First, find out how many rows we have (read lock).
        lock.acquire_read()
        try:
            total = len(self._storage._tables[table]["rows"])
        finally:
            lock.release_read()

        for start in range(0, total, batch_size):
            lock.acquire_write()
            try:
                rows = self._storage._tables[table]["rows"]
                end = min(start + batch_size, len(rows))
                for i in range(start, end):
                    if column_name not in rows[i]:
                        rows[i][column_name] = default
            finally:
                self._note_rows_mutated(table)   # rows changed in place: eq cache
                lock.release_write()

    def _strip_column(self, table: str, column_name: str) -> None:
        """Remove a column from all rows (single-pass, write-locked)."""
        lock = self._storage._get_table_lock(table)
        lock.acquire_write()
        try:
            rows = self._storage._tables[table]["rows"]
            for row in rows:
                row.pop(column_name, None)
        finally:
            self._note_rows_mutated(table)   # rows changed in place: eq cache
            lock.release_write()

    def _strip_column_concurrent(
        self, table: str, column_name: str, batch_size: int = 100
    ) -> None:
        """Remove a column from rows in batches to reduce lock contention."""
        lock = self._storage._get_table_lock(table)

        lock.acquire_read()
        try:
            total = len(self._storage._tables[table]["rows"])
        finally:
            lock.release_read()

        for start in range(0, total, batch_size):
            lock.acquire_write()
            try:
                rows = self._storage._tables[table]["rows"]
                end = min(start + batch_size, len(rows))
                for i in range(start, end):
                    rows[i].pop(column_name, None)
            finally:
                self._note_rows_mutated(table)   # rows changed in place: eq cache
                lock.release_write()

    def _rename_column(self, table: str, old_name: str, new_name: str) -> None:
        """Rename a column in all rows (single-pass, write-locked)."""
        lock = self._storage._get_table_lock(table)
        lock.acquire_write()
        try:
            rows = self._storage._tables[table]["rows"]
            for row in rows:
                if old_name in row:
                    row[new_name] = row.pop(old_name)
        finally:
            self._note_rows_mutated(table)   # rows changed in place: eq cache
            lock.release_write()

    def _rename_column_concurrent(
        self, table: str, old_name: str, new_name: str, batch_size: int = 100
    ) -> None:
        """Rename a column in rows in batches to reduce lock contention."""
        lock = self._storage._get_table_lock(table)

        lock.acquire_read()
        try:
            total = len(self._storage._tables[table]["rows"])
        finally:
            lock.release_read()

        for start in range(0, total, batch_size):
            lock.acquire_write()
            try:
                rows = self._storage._tables[table]["rows"]
                end = min(start + batch_size, len(rows))
                for i in range(start, end):
                    if old_name in rows[i]:
                        rows[i][new_name] = rows[i].pop(old_name)
            finally:
                self._note_rows_mutated(table)   # rows changed in place: eq cache
                lock.release_write()
