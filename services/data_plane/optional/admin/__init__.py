"""
Administration & Operations Module - Phase 21

Provides comprehensive database administration capabilities:
- User and role management
- Access control (GRANT/REVOKE)
- Audit logging
- Backup and restore
- System monitoring and alerting
- Configuration management
"""

from .interface import (
    # Enums
    Privilege,
    ObjectType,
    AuditEventType,
    BackupType,
    BackupStatus,
    AlertSeverity,

    # Data classes
    User,
    Role,
    Permission,
    AuditEntry,
    BackupInfo,
    SystemMetrics,
    Alert,
    ConfigParameter,

    # Interfaces
    IUserManager,
    IRoleManager,
    IAccessControl,
    IAuditLog,
    IBackupManager,
    IMonitoringService,
    IConfigManager,
)

from .users import (
    UserManager,
    RoleManager,
)

from .access_control import (
    AccessControl,
)

from .audit import (
    AuditLog,
    AuditLogger,
)

from .backup import (
    BackupManager,
)

from .monitoring import (
    MonitoringService,
    MetricsCollector,
)

from .config import (
    ConfigManager,
    DEFAULT_PARAMETERS,
)

__all__ = [
    # Enums
    'Privilege',
    'ObjectType',
    'AuditEventType',
    'BackupType',
    'BackupStatus',
    'AlertSeverity',

    # Data classes
    'User',
    'Role',
    'Permission',
    'AuditEntry',
    'BackupInfo',
    'SystemMetrics',
    'Alert',
    'ConfigParameter',

    # Interfaces
    'IUserManager',
    'IRoleManager',
    'IAccessControl',
    'IAuditLog',
    'IBackupManager',
    'IMonitoringService',
    'IConfigManager',

    # Implementations
    'UserManager',
    'RoleManager',
    'AccessControl',
    'AuditLog',
    'AuditLogger',
    'BackupManager',
    'MonitoringService',
    'MetricsCollector',
    'ConfigManager',
    'DEFAULT_PARAMETERS',
]
