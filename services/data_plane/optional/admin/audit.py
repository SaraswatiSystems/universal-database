"""
Audit Logging - Phase 21

Comprehensive audit trail for database operations.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Callable
from datetime import datetime
import threading
import uuid
from collections import deque

from .interface import (
    IAuditLog, AuditEntry, AuditEventType, ObjectType
)


class AuditLog(IAuditLog):
    """
    Audit logging service.

    Records all database operations for compliance and security auditing.
    """

    def __init__(
        self,
        max_entries: int = 100000,
        persistent_callback: Optional[Callable[[AuditEntry], None]] = None
    ):
        """
        Initialize audit log.

        Args:
            max_entries: Maximum entries to keep in memory
            persistent_callback: Optional callback for persistent storage
        """
        self._max_entries = max_entries
        self._persistent_callback = persistent_callback
        self._entries: deque = deque(maxlen=max_entries)
        self._entries_by_id: Dict[str, AuditEntry] = {}
        self._lock = threading.RLock()

        # Statistics
        self._stats = {
            'total_logged': 0,
            'by_type': {},
            'by_user': {},
            'failures': 0,
            'persist_failures': 0
        }

        # Event filters
        self._enabled_events: Optional[set] = None  # None = all enabled
        self._disabled_events: set = set()

    def log(self, entry: AuditEntry) -> None:
        """
        Log an audit entry.

        Args:
            entry: Audit entry to log
        """
        # Check if event type is enabled
        if self._disabled_events and entry.event_type in self._disabled_events:
            return

        if self._enabled_events is not None and entry.event_type not in self._enabled_events:
            return

        with self._lock:
            # Generate ID if not set
            if not entry.event_id:
                entry.event_id = str(uuid.uuid4())

            # Add to memory storage
            self._entries.append(entry)
            self._entries_by_id[entry.event_id] = entry

            # Update stats
            self._stats['total_logged'] += 1

            event_type_name = entry.event_type.name
            if event_type_name not in self._stats['by_type']:
                self._stats['by_type'][event_type_name] = 0
            self._stats['by_type'][event_type_name] += 1

            if entry.username:
                if entry.username not in self._stats['by_user']:
                    self._stats['by_user'][entry.username] = 0
                self._stats['by_user'][entry.username] += 1

            if not entry.success:
                self._stats['failures'] += 1

            # Clean up old entries from index
            if len(self._entries_by_id) > self._max_entries * 1.5:
                old_ids = set(self._entries_by_id.keys()) - {e.event_id for e in self._entries}
                for old_id in old_ids:
                    del self._entries_by_id[old_id]

        # Persist if callback provided
        if self._persistent_callback:
            try:
                self._persistent_callback(entry)
            except Exception:
                # Don't let persistence failures block logging, but count them.
                with self._lock:
                    self._stats['persist_failures'] += 1

    def query(
        self,
        start_time: Optional[datetime] = None,
        end_time: Optional[datetime] = None,
        event_types: Optional[List[AuditEventType]] = None,
        username: Optional[str] = None,
        object_name: Optional[str] = None,
        limit: int = 100
    ) -> List[AuditEntry]:
        """
        Query audit log.

        Args:
            start_time: Filter by start time
            end_time: Filter by end time
            event_types: Filter by event types
            username: Filter by username
            object_name: Filter by object name
            limit: Maximum results to return

        Returns:
            List of matching audit entries (newest first)
        """
        with self._lock:
            results = []

            # Iterate from newest to oldest
            for entry in reversed(self._entries):
                # Apply filters
                if start_time and entry.timestamp < start_time:
                    continue
                if end_time and entry.timestamp > end_time:
                    continue
                if event_types and entry.event_type not in event_types:
                    continue
                if username and entry.username != username:
                    continue
                if object_name and entry.object_name != object_name:
                    continue

                results.append(entry)

                if len(results) >= limit:
                    break

            return results

    def get_entry(self, event_id: str) -> Optional[AuditEntry]:
        """Get specific audit entry."""
        with self._lock:
            return self._entries_by_id.get(event_id)

    def purge(self, before: datetime) -> int:
        """
        Purge old audit entries.

        Args:
            before: Delete entries older than this

        Returns:
            Number of entries purged
        """
        with self._lock:
            original_count = len(self._entries)

            # Create new deque with only recent entries
            new_entries = deque(maxlen=self._max_entries)
            for entry in self._entries:
                if entry.timestamp >= before:
                    new_entries.append(entry)
                else:
                    # Remove from index
                    if entry.event_id in self._entries_by_id:
                        del self._entries_by_id[entry.event_id]

            self._entries = new_entries
            return original_count - len(self._entries)

    def enable_events(self, event_types: List[AuditEventType]) -> None:
        """Enable specific event types (disable all others)."""
        self._enabled_events = set(event_types)
        self._disabled_events.clear()

    def disable_events(self, event_types: List[AuditEventType]) -> None:
        """Disable specific event types."""
        self._disabled_events.update(event_types)
        self._enabled_events = None

    def enable_all_events(self) -> None:
        """Enable all event types."""
        self._enabled_events = None
        self._disabled_events.clear()

    def get_stats(self) -> Dict[str, Any]:
        """Get audit log statistics."""
        with self._lock:
            return {
                **self._stats,
                'current_entries': len(self._entries),
                'max_entries': self._max_entries
            }

    def search_statements(
        self,
        pattern: str,
        limit: int = 100
    ) -> List[AuditEntry]:
        """
        Search audit entries by SQL statement pattern.

        Args:
            pattern: Literal substring to search for (case-insensitive; not a regex)
            limit: Maximum results

        Returns:
            Matching entries
        """
        # AUD14-14: literal, case-insensitive substring match (no caller
        # regex, so no ReDoS) over a snapshot taken without holding the lock
        # during the scan, so log() is never stalled by a search.
        needle = str(pattern).casefold()
        with self._lock:
            snapshot = list(self._entries)
        results = []
        for entry in reversed(snapshot):
            if entry.statement and needle in entry.statement.casefold():
                results.append(entry)
                if len(results) >= limit:
                    break
        return results

    def get_user_activity(
        self,
        username: str,
        limit: int = 100
    ) -> List[AuditEntry]:
        """Get recent activity for a user."""
        return self.query(username=username, limit=limit)

    def get_failed_operations(self, limit: int = 100) -> List[AuditEntry]:
        """Get recent failed operations."""
        with self._lock:
            results = []

            for entry in reversed(self._entries):
                if not entry.success:
                    results.append(entry)
                    if len(results) >= limit:
                        break

            return results

    def get_object_history(
        self,
        object_name: str,
        limit: int = 100
    ) -> List[AuditEntry]:
        """Get history of operations on an object."""
        return self.query(object_name=object_name, limit=limit)


class AuditLogger:
    """
    Convenience class for logging audit events.

    Provides typed methods for common audit operations.
    """

    def __init__(self, audit_log: AuditLog, database: str = 'default'):
        self._audit_log = audit_log
        self._database = database

    def _log(
        self,
        event_type: AuditEventType,
        username: str,
        object_type: Optional[ObjectType] = None,
        object_name: Optional[str] = None,
        statement: Optional[str] = None,
        success: bool = True,
        error_message: Optional[str] = None,
        client_addr: Optional[str] = None,
        **details
    ) -> AuditEntry:
        """Create and log an audit entry."""
        entry = AuditEntry(
            event_id=str(uuid.uuid4()),
            event_type=event_type,
            timestamp=datetime.now(),
            username=username,
            client_addr=client_addr,
            database=self._database,
            object_type=object_type,
            object_name=object_name,
            statement=statement,
            success=success,
            error_message=error_message,
            details=details
        )
        self._audit_log.log(entry)
        return entry

    # Authentication events
    def log_login(
        self,
        username: str,
        success: bool = True,
        client_addr: Optional[str] = None,
        error_message: Optional[str] = None
    ) -> AuditEntry:
        """Log login attempt."""
        event_type = AuditEventType.LOGIN_SUCCESS if success else AuditEventType.LOGIN_FAILURE
        return self._log(
            event_type, username,
            success=success,
            error_message=error_message,
            client_addr=client_addr
        )

    def log_logout(self, username: str, client_addr: Optional[str] = None) -> AuditEntry:
        """Log logout."""
        return self._log(AuditEventType.LOGOUT, username, client_addr=client_addr)

    # DDL events
    def log_create_table(
        self,
        username: str,
        table_name: str,
        statement: Optional[str] = None,
        success: bool = True,
        **details
    ) -> AuditEntry:
        """Log CREATE TABLE."""
        return self._log(
            AuditEventType.CREATE_TABLE, username,
            object_type=ObjectType.TABLE,
            object_name=table_name,
            statement=statement,
            success=success,
            **details
        )

    def log_drop_table(
        self,
        username: str,
        table_name: str,
        statement: Optional[str] = None,
        success: bool = True,
        **details
    ) -> AuditEntry:
        """Log DROP TABLE."""
        return self._log(
            AuditEventType.DROP_TABLE, username,
            object_type=ObjectType.TABLE,
            object_name=table_name,
            statement=statement,
            success=success,
            **details
        )

    # DML events
    def log_select(
        self,
        username: str,
        table_name: str,
        statement: Optional[str] = None,
        rows_returned: int = 0,
        **details
    ) -> AuditEntry:
        """Log SELECT query."""
        return self._log(
            AuditEventType.SELECT, username,
            object_type=ObjectType.TABLE,
            object_name=table_name,
            statement=statement,
            rows_returned=rows_returned,
            **details
        )

    def log_insert(
        self,
        username: str,
        table_name: str,
        statement: Optional[str] = None,
        rows_affected: int = 0,
        success: bool = True,
        **details
    ) -> AuditEntry:
        """Log INSERT."""
        return self._log(
            AuditEventType.INSERT, username,
            object_type=ObjectType.TABLE,
            object_name=table_name,
            statement=statement,
            success=success,
            rows_affected=rows_affected,
            **details
        )

    def log_update(
        self,
        username: str,
        table_name: str,
        statement: Optional[str] = None,
        rows_affected: int = 0,
        success: bool = True,
        **details
    ) -> AuditEntry:
        """Log UPDATE."""
        return self._log(
            AuditEventType.UPDATE, username,
            object_type=ObjectType.TABLE,
            object_name=table_name,
            statement=statement,
            success=success,
            rows_affected=rows_affected,
            **details
        )

    def log_delete(
        self,
        username: str,
        table_name: str,
        statement: Optional[str] = None,
        rows_affected: int = 0,
        success: bool = True,
        **details
    ) -> AuditEntry:
        """Log DELETE."""
        return self._log(
            AuditEventType.DELETE, username,
            object_type=ObjectType.TABLE,
            object_name=table_name,
            statement=statement,
            success=success,
            rows_affected=rows_affected,
            **details
        )

    # Admin events
    def log_grant(
        self,
        username: str,
        grantee: str,
        object_name: str,
        privileges: List[str],
        **details
    ) -> AuditEntry:
        """Log GRANT."""
        return self._log(
            AuditEventType.GRANT, username,
            object_name=object_name,
            grantee=grantee,
            privileges=privileges,
            **details
        )

    def log_revoke(
        self,
        username: str,
        grantee: str,
        object_name: str,
        privileges: List[str],
        **details
    ) -> AuditEntry:
        """Log REVOKE."""
        return self._log(
            AuditEventType.REVOKE, username,
            object_name=object_name,
            grantee=grantee,
            privileges=privileges,
            **details
        )

    def log_create_user(
        self,
        username: str,
        new_username: str,
        success: bool = True,
        **details
    ) -> AuditEntry:
        """Log CREATE USER."""
        return self._log(
            AuditEventType.CREATE_USER, username,
            success=success,
            new_username=new_username,
            **details
        )

    def log_drop_user(
        self,
        username: str,
        dropped_username: str,
        success: bool = True,
        **details
    ) -> AuditEntry:
        """Log DROP USER."""
        return self._log(
            AuditEventType.DROP_USER, username,
            success=success,
            dropped_username=dropped_username,
            **details
        )

    # Backup events
    def log_backup_start(
        self,
        username: str,
        backup_id: str,
        backup_type: str,
        **details
    ) -> AuditEntry:
        """Log backup start."""
        return self._log(
            AuditEventType.BACKUP_START, username,
            backup_id=backup_id,
            backup_type=backup_type,
            **details
        )

    def log_backup_complete(
        self,
        username: str,
        backup_id: str,
        success: bool = True,
        error_message: Optional[str] = None,
        **details
    ) -> AuditEntry:
        """Log backup completion."""
        return self._log(
            AuditEventType.BACKUP_COMPLETE, username,
            backup_id=backup_id,
            success=success,
            error_message=error_message,
            **details
        )

    def log_config_change(
        self,
        username: str,
        parameter: str,
        old_value: Any,
        new_value: Any,
        **details
    ) -> AuditEntry:
        """Log configuration change."""
        return self._log(
            AuditEventType.CONFIG_CHANGE, username,
            parameter=parameter,
            old_value=old_value,
            new_value=new_value,
            **details
        )
