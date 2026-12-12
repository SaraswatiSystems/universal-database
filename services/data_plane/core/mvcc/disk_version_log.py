"""
Disk-Backed MVCC Version Log

Persists version chain operations to an append-only log on disk so that
MVCC state can be recovered after a crash.  Works alongside the in-memory
InProcessVersionStore — writes go to both memory and disk, and on startup
the log is replayed to reconstruct the in-memory version chains.

Log entry format (binary, little-endian):
    [4B magic][1B op_type][8B version_id][4B txn_id_len][txn_id_bytes]
    [4B table_len][table_bytes][4B row_id_len][row_id_bytes]
    [8B timestamp][4B data_len][data_json_bytes][4B checksum]
"""

import hashlib
import json
import os
import struct
import threading
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from .interface import RowVersion


# Log constants
LOG_MAGIC = b'MVLG'
ENTRY_HEADER_FMT = '<4sB'  # magic + op_type

# Operation types
OP_CREATE = 1
OP_DELETE = 2      # mark_deleted
OP_UPDATE = 3
OP_GC_REMOVE = 4  # garbage-collected version removal
OP_CHECKPOINT = 5  # checkpoint marker


class VersionLogEntry:
    """A single entry in the version log."""
    __slots__ = (
        'op_type', 'version_id', 'txn_id', 'table', 'row_id',
        'timestamp', 'data', 'offset',
    )

    def __init__(self, op_type: int, version_id: int, txn_id: str,
                 table: str, row_id: str, timestamp: int,
                 data: Optional[Dict[str, Any]] = None, offset: int = 0):
        self.op_type = op_type
        self.version_id = version_id
        self.txn_id = txn_id
        self.table = table
        self.row_id = row_id
        self.timestamp = timestamp
        self.data = data
        self.offset = offset


class DiskVersionLog:
    """Append-only disk log for MVCC version operations.

    Provides crash recovery for the in-memory MVCC version store by
    recording all version chain mutations to a sequential log file.

    Args:
        log_dir: Directory to store log files
        sync_on_write: Call fsync after every write (durability vs speed)
        max_log_size: Maximum log size before rotation (bytes)
    """

    LOG_FILENAME = 'mvcc_version.log'
    CHECKPOINT_FILENAME = 'mvcc_checkpoint.json'

    def __init__(self, log_dir: str = './data/mvcc',
                 sync_on_write: bool = False,
                 max_log_size: int = 64 * 1024 * 1024):
        self._log_dir = Path(log_dir)
        self._log_dir.mkdir(parents=True, exist_ok=True)
        self._sync_on_write = sync_on_write
        self._max_log_size = max_log_size

        self._log_path = self._log_dir / self.LOG_FILENAME
        self._checkpoint_path = self._log_dir / self.CHECKPOINT_FILENAME

        self._lock = threading.Lock()
        self._log_file = None
        self._current_offset = 0
        self._entries_since_checkpoint = 0

        # Stats
        self._total_writes = 0
        self._total_bytes_written = 0

        self._open_log()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def log_create(self, table: str, row_id: str, version_id: int,
                   txn_id: str, timestamp: int,
                   data: Dict[str, Any]) -> None:
        """Log a version creation."""
        self._append_entry(OP_CREATE, version_id, txn_id, table,
                           row_id, timestamp, data)

    def log_delete(self, table: str, row_id: str, version_id: int,
                   txn_id: str, timestamp: int) -> None:
        """Log a version deletion (mark_deleted)."""
        self._append_entry(OP_DELETE, version_id, txn_id, table,
                           row_id, timestamp)

    def log_update(self, table: str, row_id: str, version_id: int,
                   txn_id: str, timestamp: int,
                   data: Dict[str, Any]) -> None:
        """Log a version update (new version in chain)."""
        self._append_entry(OP_UPDATE, version_id, txn_id, table,
                           row_id, timestamp, data)

    def log_gc_remove(self, table: str, row_id: str,
                      version_id: int) -> None:
        """Log a garbage-collected version removal."""
        self._append_entry(OP_GC_REMOVE, version_id, '', table,
                           row_id, 0)

    def replay(self) -> List[VersionLogEntry]:
        """Replay the log from the beginning (or last checkpoint).

        Returns:
            List of log entries in order
        """
        entries = []
        start_offset = self._get_checkpoint_offset()

        try:
            with open(self._log_path, 'rb') as f:
                if start_offset > 0:
                    f.seek(start_offset)

                while True:
                    entry = self._read_entry(f)
                    if entry is None:
                        break
                    entries.append(entry)
        except FileNotFoundError:
            pass

        return entries

    def checkpoint(self, min_active_ts: int) -> Dict[str, Any]:
        """Write a checkpoint marker and record the current offset.

        After a checkpoint, replay only needs to read from this point.

        Args:
            min_active_ts: Minimum active transaction timestamp

        Returns:
            Checkpoint metadata
        """
        with self._lock:
            # Write checkpoint entry
            self._append_entry(OP_CHECKPOINT, 0, '', '', '', min_active_ts)

            checkpoint_data = {
                'offset': self._current_offset,
                'min_active_ts': min_active_ts,
                'timestamp': time.time(),
                'entries_since_last': self._entries_since_checkpoint,
            }

            with open(self._checkpoint_path, 'w') as f:
                json.dump(checkpoint_data, f)

            self._entries_since_checkpoint = 0
            return checkpoint_data

    def truncate_before_checkpoint(self) -> int:
        """Truncate log entries before the last checkpoint.

        Creates a new log file containing only entries after the checkpoint,
        then atomically replaces the old log.

        Returns:
            Number of bytes reclaimed
        """
        checkpoint_offset = self._get_checkpoint_offset()
        if checkpoint_offset <= 0:
            return 0

        with self._lock:
            # Close current log
            if self._log_file:
                self._log_file.close()

            old_size = self._log_path.stat().st_size if self._log_path.exists() else 0

            # Copy entries after checkpoint to a temp file
            temp_path = self._log_path.with_suffix('.tmp')
            bytes_kept = 0

            with open(self._log_path, 'rb') as old_f:
                old_f.seek(checkpoint_offset)
                with open(temp_path, 'wb') as new_f:
                    while True:
                        chunk = old_f.read(8192)
                        if not chunk:
                            break
                        new_f.write(chunk)
                        bytes_kept += len(chunk)

            # Atomic replace
            temp_path.replace(self._log_path)

            # Update checkpoint offset
            if self._checkpoint_path.exists():
                with open(self._checkpoint_path, 'r') as f:
                    cp = json.load(f)
                cp['offset'] = 0
                with open(self._checkpoint_path, 'w') as f:
                    json.dump(cp, f)

            # Reopen log
            self._current_offset = bytes_kept
            self._open_log()

            return old_size - bytes_kept

    def close(self) -> None:
        """Close the log file."""
        with self._lock:
            if self._log_file:
                self._log_file.close()
                self._log_file = None

    def get_stats(self) -> Dict[str, Any]:
        """Get log statistics."""
        with self._lock:
            log_size = self._log_path.stat().st_size if self._log_path.exists() else 0
            return {
                'log_path': str(self._log_path),
                'log_size_bytes': log_size,
                'current_offset': self._current_offset,
                'total_writes': self._total_writes,
                'total_bytes_written': self._total_bytes_written,
                'entries_since_checkpoint': self._entries_since_checkpoint,
                'sync_on_write': self._sync_on_write,
            }

    # ------------------------------------------------------------------
    # Internal methods
    # ------------------------------------------------------------------

    def _open_log(self) -> None:
        """Open or create the log file for appending."""
        self._log_file = open(self._log_path, 'ab')
        self._current_offset = self._log_file.tell()

    def _get_checkpoint_offset(self) -> int:
        """Get the byte offset of the last checkpoint."""
        if not self._checkpoint_path.exists():
            return 0
        try:
            with open(self._checkpoint_path, 'r') as f:
                cp = json.load(f)
            return cp.get('offset', 0)
        except (json.JSONDecodeError, KeyError):
            return 0

    def _append_entry(self, op_type: int, version_id: int,
                      txn_id: str, table: str, row_id: str,
                      timestamp: int,
                      data: Optional[Dict[str, Any]] = None) -> None:
        """Serialize and append a log entry."""
        txn_bytes = txn_id.encode('utf-8')
        table_bytes = table.encode('utf-8')
        row_bytes = row_id.encode('utf-8')
        data_bytes = json.dumps(data).encode('utf-8') if data else b''

        # Build the record
        record = bytearray()
        record.extend(LOG_MAGIC)
        record.extend(struct.pack('<B', op_type))
        record.extend(struct.pack('<Q', version_id))
        record.extend(struct.pack('<I', len(txn_bytes)))
        record.extend(txn_bytes)
        record.extend(struct.pack('<I', len(table_bytes)))
        record.extend(table_bytes)
        record.extend(struct.pack('<I', len(row_bytes)))
        record.extend(row_bytes)
        record.extend(struct.pack('<Q', timestamp))
        record.extend(struct.pack('<I', len(data_bytes)))
        record.extend(data_bytes)

        # CRC32 checksum over everything before the checksum itself
        import binascii
        checksum = binascii.crc32(bytes(record)) & 0xFFFFFFFF
        record.extend(struct.pack('<I', checksum))

        with self._lock:
            if self._log_file is None:
                self._open_log()
            self._log_file.write(bytes(record))
            if self._sync_on_write:
                self._log_file.flush()
                os.fsync(self._log_file.fileno())
            self._current_offset += len(record)
            self._total_writes += 1
            self._total_bytes_written += len(record)
            self._entries_since_checkpoint += 1

    def _read_entry(self, f) -> Optional[VersionLogEntry]:
        """Read a single entry from the file. Returns None at EOF or on error."""
        import binascii

        start_pos = f.tell()

        # Read magic + op_type
        header = f.read(5)
        if len(header) < 5:
            return None
        magic = header[:4]
        if magic != LOG_MAGIC:
            return None
        op_type = struct.unpack('<B', header[4:5])[0]

        # version_id
        raw = f.read(8)
        if len(raw) < 8:
            return None
        version_id = struct.unpack('<Q', raw)[0]

        # txn_id
        raw = f.read(4)
        if len(raw) < 4:
            return None
        txn_len = struct.unpack('<I', raw)[0]
        txn_id = f.read(txn_len).decode('utf-8') if txn_len > 0 else ''

        # table
        raw = f.read(4)
        if len(raw) < 4:
            return None
        tbl_len = struct.unpack('<I', raw)[0]
        table = f.read(tbl_len).decode('utf-8') if tbl_len > 0 else ''

        # row_id
        raw = f.read(4)
        if len(raw) < 4:
            return None
        row_len = struct.unpack('<I', raw)[0]
        row_id = f.read(row_len).decode('utf-8') if row_len > 0 else ''

        # timestamp
        raw = f.read(8)
        if len(raw) < 8:
            return None
        timestamp = struct.unpack('<Q', raw)[0]

        # data
        raw = f.read(4)
        if len(raw) < 4:
            return None
        data_len = struct.unpack('<I', raw)[0]
        data_bytes = f.read(data_len) if data_len > 0 else b''
        data = json.loads(data_bytes.decode('utf-8')) if data_bytes else None

        # checksum
        raw = f.read(4)
        if len(raw) < 4:
            return None
        stored_checksum = struct.unpack('<I', raw)[0]

        # Verify checksum (reconstruct the record without the checksum)
        end_pos = f.tell()
        record_len = end_pos - start_pos - 4  # exclude checksum
        f.seek(start_pos)
        record_data = f.read(record_len)
        f.seek(end_pos)  # restore position

        computed = binascii.crc32(record_data) & 0xFFFFFFFF
        if computed != stored_checksum:
            return None  # Corrupted entry

        return VersionLogEntry(
            op_type=op_type,
            version_id=version_id,
            txn_id=txn_id,
            table=table,
            row_id=row_id,
            timestamp=timestamp,
            data=data,
            offset=start_pos,
        )
