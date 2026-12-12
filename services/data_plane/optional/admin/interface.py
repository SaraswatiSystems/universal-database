"""
Administration & Operations Interfaces - Phase 21

Defines interfaces for user management, access control, backup/restore,
monitoring, configuration, and audit logging.
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set, Callable, Tuple
from enum import Enum, auto
from datetime import datetime


class Privilege(Enum):
    """Database privileges."""
    SELECT = auto()
    INSERT = auto()
    UPDATE = auto()
    DELETE = auto()
    CREATE = auto()
    DROP = auto()
    ALTER = auto()
    INDEX = auto()
    TRUNCATE = auto()
    REFERENCES = auto()
    TRIGGER = auto()
    EXECUTE = auto()
    USAGE = auto()
    ALL = auto()


class ObjectType(Enum):
    """Database object types for permissions."""
    DATABASE = auto()
    SCHEMA = auto()
    TABLE = auto()
    COLUMN = auto()
    INDEX = auto()
    SEQUENCE = auto()
    FUNCTION = auto()
    PROCEDURE = auto()


class AuditEventType(Enum):
    """Types of auditable events."""
    # Authentication
    LOGIN_SUCCESS = auto()
    LOGIN_FAILURE = auto()
    LOGOUT = auto()

    # DDL
    CREATE_TABLE = auto()
    DROP_TABLE = auto()
    ALTER_TABLE = auto()
    CREATE_INDEX = auto()
    DROP_INDEX = auto()

    # DML
    INSERT = auto()
    UPDATE = auto()
    DELETE = auto()
    SELECT = auto()
    TRUNCATE = auto()

    # Admin
    GRANT = auto()
    REVOKE = auto()
    CREATE_USER = auto()
    DROP_USER = auto()
    ALTER_USER = auto()
    CREATE_ROLE = auto()
    DROP_ROLE = auto()

    # Backup/Restore
    BACKUP_START = auto()
    BACKUP_COMPLETE = auto()
    RESTORE_START = auto()
    RESTORE_COMPLETE = auto()

    # System
    CONFIG_CHANGE = auto()
    SYSTEM_START = auto()
    SYSTEM_STOP = auto()


class BackupType(Enum):
    """Types of database backups."""
    FULL = auto()
    INCREMENTAL = auto()
    DIFFERENTIAL = auto()
    SNAPSHOT = auto()


class BackupStatus(Enum):
    """Backup operation status."""
    PENDING = auto()
    IN_PROGRESS = auto()
    COMPLETED = auto()
    FAILED = auto()
    CANCELLED = auto()


class AlertSeverity(Enum):
    """Alert severity levels."""
    INFO = auto()
    WARNING = auto()
    ERROR = auto()
    CRITICAL = auto()


@dataclass
class User:
    """Database user."""
    username: str
    password_hash: str
    created_at: datetime = field(default_factory=datetime.now)
    last_login: Optional[datetime] = None
    is_active: bool = True
    is_superuser: bool = False
    roles: Set[str] = field(default_factory=set)
    attributes: Dict[str, Any] = field(default_factory=dict)
    must_change_password: bool = False


@dataclass
class Role:
    """Database role for grouping privileges."""
    name: str
    created_at: datetime = field(default_factory=datetime.now)
    is_system: bool = False
    privileges: Dict[str, Set[Privilege]] = field(default_factory=dict)  # object -> privileges
    members: Set[str] = field(default_factory=set)  # usernames
    parent_roles: Set[str] = field(default_factory=set)  # role inheritance


@dataclass
class Permission:
    """Permission grant."""
    grantee: str  # username or role
    object_type: ObjectType
    object_name: str
    privileges: Set[Privilege]
    granted_by: str
    granted_at: datetime = field(default_factory=datetime.now)
    with_grant_option: bool = False
    # AUD14-9: 'user' or 'role'. None only on grants loaded from metadata
    # written before AUD14-9; AccessControl.replace_permissions resolves it.
    grantee_type: Optional[str] = None
    # AUD14-10 round 3: per-privilege provenance, one entry per
    # (privilege, grantor) with its own grant-option flag:
    # [(Privilege, granted_by, with_grant_option), ...]. AccessControl keeps
    # it authoritative; privileges/granted_by/with_grant_option above are
    # derived from it (privileges = union, granted_by = first grantor,
    # with_grant_option = every privilege has the option from some grantor).
    # Empty on grants written before round 3; replace_permissions expands
    # those from the old fields.
    provenance: List[Tuple[Any, str, bool]] = field(default_factory=list)


@dataclass
class AuditEntry:
    """Audit log entry."""
    event_id: str
    event_type: AuditEventType
    timestamp: datetime
    username: str
    client_addr: Optional[str] = None
    database: Optional[str] = None
    object_type: Optional[ObjectType] = None
    object_name: Optional[str] = None
    statement: Optional[str] = None
    success: bool = True
    error_message: Optional[str] = None
    details: Dict[str, Any] = field(default_factory=dict)


@dataclass
class BackupInfo:
    """Backup metadata."""
    backup_id: str
    backup_type: BackupType
    status: BackupStatus
    started_at: datetime
    completed_at: Optional[datetime] = None
    size_bytes: int = 0
    path: str = ""
    tables: List[str] = field(default_factory=list)
    checksum: Optional[str] = None
    base_backup_id: Optional[str] = None  # For incremental
    error_message: Optional[str] = None


@dataclass
class SystemMetrics:
    """System health and performance metrics."""
    timestamp: datetime
    # Connection metrics
    active_connections: int = 0
    total_connections: int = 0
    max_connections: int = 100

    # Query metrics
    queries_per_second: float = 0.0
    avg_query_time_ms: float = 0.0
    slow_queries: int = 0

    # Storage metrics
    total_size_bytes: int = 0
    tables_count: int = 0
    indexes_count: int = 0

    # Memory metrics
    cache_hit_ratio: float = 0.0
    buffer_pool_usage: float = 0.0

    # Transaction metrics
    active_transactions: int = 0
    commits_per_second: float = 0.0
    rollbacks_per_second: float = 0.0

    # Custom metrics
    custom: Dict[str, Any] = field(default_factory=dict)


@dataclass
class Alert:
    """System alert."""
    alert_id: str
    severity: AlertSeverity
    title: str
    message: str
    timestamp: datetime
    metric_name: Optional[str] = None
    metric_value: Optional[float] = None
    threshold: Optional[float] = None
    acknowledged: bool = False
    resolved: bool = False


@dataclass
class ConfigParameter:
    """Configuration parameter."""
    name: str
    value: Any
    default_value: Any
    description: str
    data_type: str  # 'int', 'float', 'bool', 'str'
    min_value: Optional[Any] = None
    max_value: Optional[Any] = None
    requires_restart: bool = False
    is_dynamic: bool = True  # Can be changed at runtime


class IUserManager(ABC):
    """Interface for user management."""

    @abstractmethod
    def create_user(
        self,
        username: str,
        password: str,
        is_superuser: bool = False,
        **attributes
    ) -> User:
        """Create a new user."""
        pass

    @abstractmethod
    def drop_user(self, username: str) -> bool:
        """Drop a user."""
        pass

    @abstractmethod
    def alter_user(self, username: str, **changes) -> User:
        """Modify user attributes."""
        pass

    @abstractmethod
    def get_user(self, username: str) -> Optional[User]:
        """Get user by username."""
        pass

    @abstractmethod
    def list_users(self) -> List[User]:
        """List all users."""
        pass

    @abstractmethod
    def authenticate(self, username: str, password: str) -> bool:
        """Authenticate user credentials."""
        pass

    @abstractmethod
    def change_password(self, username: str, new_password: str) -> bool:
        """Change user password."""
        pass


class IRoleManager(ABC):
    """Interface for role management."""

    @abstractmethod
    def create_role(self, name: str, **attributes) -> Role:
        """Create a new role."""
        pass

    @abstractmethod
    def drop_role(self, name: str) -> bool:
        """Drop a role."""
        pass

    @abstractmethod
    def get_role(self, name: str) -> Optional[Role]:
        """Get role by name."""
        pass

    @abstractmethod
    def list_roles(self) -> List[Role]:
        """List all roles."""
        pass

    @abstractmethod
    def grant_role(self, role_name: str, grantee: str) -> bool:
        """Grant role to user or another role."""
        pass

    @abstractmethod
    def revoke_role(self, role_name: str, grantee: str) -> bool:
        """Revoke role from user or another role."""
        pass


class IAccessControl(ABC):
    """Interface for access control and privilege management."""

    @abstractmethod
    def grant(
        self,
        privileges: Set[Privilege],
        object_type: ObjectType,
        object_name: str,
        grantee: str,
        granted_by: str,
        with_grant_option: bool = False
    ) -> Permission:
        """Grant privileges on an object."""
        pass

    @abstractmethod
    def revoke(
        self,
        privileges: Set[Privilege],
        object_type: ObjectType,
        object_name: str,
        grantee: str
    ) -> bool:
        """Revoke privileges on an object."""
        pass

    @abstractmethod
    def check_privilege(
        self,
        username: str,
        privilege: Privilege,
        object_type: ObjectType,
        object_name: str
    ) -> bool:
        """Check if user has privilege on object."""
        pass

    @abstractmethod
    def get_permissions(
        self,
        grantee: Optional[str] = None,
        object_name: Optional[str] = None
    ) -> List[Permission]:
        """Get permissions, optionally filtered."""
        pass


class IAuditLog(ABC):
    """Interface for audit logging."""

    @abstractmethod
    def log(self, entry: AuditEntry) -> None:
        """Log an audit entry."""
        pass

    @abstractmethod
    def query(
        self,
        start_time: Optional[datetime] = None,
        end_time: Optional[datetime] = None,
        event_types: Optional[List[AuditEventType]] = None,
        username: Optional[str] = None,
        object_name: Optional[str] = None,
        limit: int = 100
    ) -> List[AuditEntry]:
        """Query audit log."""
        pass

    @abstractmethod
    def get_entry(self, event_id: str) -> Optional[AuditEntry]:
        """Get specific audit entry."""
        pass

    @abstractmethod
    def purge(self, before: datetime) -> int:
        """Purge old audit entries."""
        pass


class IBackupManager(ABC):
    """Interface for backup and restore operations."""

    @abstractmethod
    def create_backup(
        self,
        backup_type: BackupType = BackupType.FULL,
        tables: Optional[List[str]] = None,
        path: Optional[str] = None
    ) -> BackupInfo:
        """Create a database backup."""
        pass

    @abstractmethod
    def restore_backup(
        self,
        backup_id: str,
        target_tables: Optional[List[str]] = None
    ) -> bool:
        """Restore from a backup."""
        pass

    @abstractmethod
    def get_backup(self, backup_id: str) -> Optional[BackupInfo]:
        """Get backup metadata."""
        pass

    @abstractmethod
    def list_backups(
        self,
        backup_type: Optional[BackupType] = None,
        status: Optional[BackupStatus] = None
    ) -> List[BackupInfo]:
        """List backups."""
        pass

    @abstractmethod
    def delete_backup(self, backup_id: str) -> bool:
        """Delete a backup."""
        pass

    @abstractmethod
    def verify_backup(self, backup_id: str) -> bool:
        """Verify backup integrity."""
        pass


class IMonitoringService(ABC):
    """Interface for system monitoring."""

    @abstractmethod
    def get_metrics(self) -> SystemMetrics:
        """Get current system metrics."""
        pass

    @abstractmethod
    def get_metric_history(
        self,
        metric_name: str,
        start_time: datetime,
        end_time: datetime
    ) -> List[Dict[str, Any]]:
        """Get metric history."""
        pass

    @abstractmethod
    def register_alert_rule(
        self,
        name: str,
        metric_name: str,
        condition: str,  # 'gt', 'lt', 'eq', 'gte', 'lte'
        threshold: float,
        severity: AlertSeverity,
        callback: Optional[Callable[[Alert], None]] = None
    ) -> bool:
        """Register an alert rule."""
        pass

    @abstractmethod
    def get_alerts(
        self,
        severity: Optional[AlertSeverity] = None,
        unresolved_only: bool = False
    ) -> List[Alert]:
        """Get alerts."""
        pass

    @abstractmethod
    def acknowledge_alert(self, alert_id: str) -> bool:
        """Acknowledge an alert."""
        pass

    @abstractmethod
    def resolve_alert(self, alert_id: str) -> bool:
        """Resolve an alert."""
        pass


class IConfigManager(ABC):
    """Interface for configuration management."""

    @abstractmethod
    def get(self, name: str) -> Any:
        """Get configuration value."""
        pass

    @abstractmethod
    def set(self, name: str, value: Any) -> bool:
        """Set configuration value."""
        pass

    @abstractmethod
    def get_parameter(self, name: str) -> Optional[ConfigParameter]:
        """Get configuration parameter with metadata."""
        pass

    @abstractmethod
    def list_parameters(self) -> List[ConfigParameter]:
        """List all configuration parameters."""
        pass

    @abstractmethod
    def reset(self, name: str) -> bool:
        """Reset parameter to default."""
        pass

    @abstractmethod
    def reload(self) -> bool:
        """Reload configuration from source."""
        pass
