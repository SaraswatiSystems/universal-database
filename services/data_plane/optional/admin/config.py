"""
Configuration Manager - Phase 21

Runtime configuration management with validation and persistence.
"""

from dataclasses import dataclass, field, replace
from typing import Any, Dict, List, Optional, Callable
from datetime import datetime
import threading
import json
import os

from .interface import IConfigManager, ConfigParameter


# Default configuration parameters
DEFAULT_PARAMETERS = [
    ConfigParameter(
        name='max_connections',
        value=100,
        default_value=100,
        description='Maximum number of concurrent connections',
        data_type='int',
        min_value=1,
        max_value=10000,
        requires_restart=False
    ),
    ConfigParameter(
        name='query_timeout_ms',
        value=30000,
        default_value=30000,
        description='Default query timeout in milliseconds',
        data_type='int',
        min_value=100,
        max_value=3600000
    ),
    ConfigParameter(
        name='cache_size_mb',
        value=256,
        default_value=256,
        description='Query cache size in megabytes',
        data_type='int',
        min_value=16,
        max_value=16384,
        requires_restart=True
    ),
    ConfigParameter(
        name='buffer_pool_size_mb',
        value=512,
        default_value=512,
        description='Buffer pool size in megabytes',
        data_type='int',
        min_value=64,
        max_value=65536,
        requires_restart=True
    ),
    ConfigParameter(
        name='log_level',
        value='INFO',
        default_value='INFO',
        description='Logging level (DEBUG, INFO, WARNING, ERROR)',
        data_type='str'
    ),
    ConfigParameter(
        name='slow_query_threshold_ms',
        value=1000,
        default_value=1000,
        description='Threshold for slow query logging in milliseconds',
        data_type='int',
        min_value=0,
        max_value=60000
    ),
    ConfigParameter(
        name='enable_query_cache',
        value=True,
        default_value=True,
        description='Enable query result caching',
        data_type='bool'
    ),
    ConfigParameter(
        name='enable_profiling',
        value=False,
        default_value=False,
        description='Enable query profiling',
        data_type='bool'
    ),
    ConfigParameter(
        name='enable_audit_log',
        value=True,
        default_value=True,
        description='Enable audit logging',
        data_type='bool'
    ),
    ConfigParameter(
        name='max_result_rows',
        value=10000,
        default_value=10000,
        description='Maximum rows returned in a single query',
        data_type='int',
        min_value=1,
        max_value=1000000
    ),
    ConfigParameter(
        name='checkpoint_interval_seconds',
        value=300,
        default_value=300,
        description='Interval between checkpoints in seconds',
        data_type='int',
        min_value=30,
        max_value=3600,
        requires_restart=True
    ),
    ConfigParameter(
        name='wal_sync_mode',
        value='fsync',
        default_value='fsync',
        description='WAL synchronization mode (none, fsync, fdatasync)',
        data_type='str',
        requires_restart=True
    ),
    ConfigParameter(
        name='autovacuum_enabled',
        value=True,
        default_value=True,
        description='Enable automatic vacuum',
        data_type='bool'
    ),
    ConfigParameter(
        name='autovacuum_threshold',
        value=1000,
        default_value=1000,
        description='Minimum rows to trigger autovacuum',
        data_type='int',
        min_value=0,
        max_value=1000000
    ),
    ConfigParameter(
        name='parallel_query_workers',
        value=4,
        default_value=4,
        description='Number of parallel query workers',
        data_type='int',
        min_value=0,
        max_value=64,
        requires_restart=True
    ),
    ConfigParameter(
        name='lock_timeout_ms',
        value=10000,
        default_value=10000,
        description='Lock acquisition timeout in milliseconds',
        data_type='int',
        min_value=0,
        max_value=300000
    ),
    ConfigParameter(
        name='statement_timeout_ms',
        value=0,
        default_value=0,
        description='Statement timeout (0 = disabled)',
        data_type='int',
        min_value=0,
        max_value=86400000
    ),
    ConfigParameter(
        name='max_parallel_workers_per_query',
        value=2,
        default_value=2,
        description='Maximum parallel workers per query',
        data_type='int',
        min_value=0,
        max_value=16
    ),
]


# Allowed values for enumerated string parameters (AUD14-13).
ALLOWED_VALUES: Dict[str, frozenset] = {
    'log_level': frozenset({'DEBUG', 'INFO', 'WARNING', 'ERROR'}),
    'wal_sync_mode': frozenset({'none', 'fsync', 'fdatasync'}),
}

MAX_STR_LEN = 256

_BOOL_STRINGS = {
    'true': True, 'yes': True, '1': True, 'on': True,
    'false': False, 'no': False, '0': False, 'off': False,
}


class ConfigManager(IConfigManager):
    """
    Configuration management service.

    Handles runtime configuration with validation, persistence, and change notifications.
    """

    def __init__(
        self,
        config_file: Optional[str] = None,
        on_change_callback: Optional[Callable[[str, Any, Any], None]] = None
    ):
        """
        Initialize configuration manager.

        Args:
            config_file: Path to configuration file
            on_change_callback: Callback(name, old_value, new_value) on changes
        """
        self._config_file = config_file
        self._on_change_callback = on_change_callback
        self._parameters: Dict[str, ConfigParameter] = {}
        self._lock = threading.RLock()
        self.load_errors: List[str] = []

        # Load default parameters
        for param in DEFAULT_PARAMETERS:
            self._parameters[param.name] = ConfigParameter(
                name=param.name,
                value=param.default_value,
                default_value=param.default_value,
                description=param.description,
                data_type=param.data_type,
                min_value=param.min_value,
                max_value=param.max_value,
                requires_restart=param.requires_restart,
                is_dynamic=param.is_dynamic
            )

        # Load from file if exists
        if config_file:
            self._load_from_file()

    def _load_from_file(self) -> None:
        """Load configuration from file."""
        if not self._config_file or not os.path.exists(self._config_file):
            return

        errors: List[str] = []
        try:
            with open(self._config_file, 'r') as f:
                config = json.load(f)
        except (OSError, ValueError) as exc:
            self.load_errors = [f"cannot read config file: {exc}"]
            return
        if not isinstance(config, dict):
            self.load_errors = ["config file is not a JSON object"]
            return

        for name, value in config.items():
            param = self._parameters.get(name)
            if param is None:
                errors.append(f"{name}: unknown parameter (ignored)")
                continue
            try:
                param.value = self._validate_value(param, value)
            except ValueError as exc:
                errors.append(f"{name}: {exc} (ignored)")
        self.load_errors = errors

    def _commit(self, changes: Dict[str, Any]) -> List[tuple]:
        """Save a candidate then apply it to memory (caller holds lock).

        Returns (name, old, new) for each changed parameter. On IOError
        memory is left unchanged.
        """
        candidate = {n: p.value for n, p in self._parameters.items()}
        candidate.update(changes)
        self._save_to_file(candidate)
        changed = []
        for name, new in changes.items():
            param = self._parameters[name]
            old = param.value
            param.value = new
            if old != new or type(old) is not type(new):
                changed.append((name, old, new))
        return changed

    def _fire(self, changed: List[tuple]) -> None:
        """Invoke the change callback outside the lock."""
        if not self._on_change_callback:
            return
        for name, old, new in changed:
            try:
                self._on_change_callback(name, old, new)
            except Exception:
                pass

    def _save_to_file(self, values: Optional[Dict[str, Any]] = None) -> None:
        """Save configuration to file.

        Args:
            values: Candidate ``{name: value}`` map to persist; defaults to
                the in-memory values.
        """
        if not self._config_file:
            return

        config = values if values is not None else {
            name: param.value
            for name, param in self._parameters.items()
        }
        target = os.path.abspath(self._config_file)
        tmp_path = f"{target}.tmp.{os.getpid()}.{threading.get_ident()}"
        try:
            with open(tmp_path, 'w') as f:
                json.dump(config, f, indent=2)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_path, target)
            try:
                dir_fd = os.open(os.path.dirname(target) or '.', os.O_RDONLY)
                try:
                    os.fsync(dir_fd)
                finally:
                    os.close(dir_fd)
            except OSError:
                pass  # directory fsync unsupported on some platforms
        except (OSError, TypeError, ValueError) as exc:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass
            raise IOError(
                f"Failed to save configuration to '{self._config_file}': {exc}"
            ) from exc

    def get(self, name: str) -> Any:
        """
        Get configuration value.

        Args:
            name: Parameter name

        Returns:
            Current value

        Raises:
            KeyError: If parameter not found
        """
        with self._lock:
            if name not in self._parameters:
                raise KeyError(f"Unknown configuration parameter: {name}")
            return self._parameters[name].value

    def set(self, name: str, value: Any) -> bool:
        """
        Set configuration value.

        Args:
            name: Parameter name
            value: New value

        Returns:
            True if set successfully

        Raises:
            KeyError: If parameter not found
            ValueError: If value is invalid
        """
        with self._lock:
            if name not in self._parameters:
                raise KeyError(f"Unknown configuration parameter: {name}")

            validated_value = self._validate_value(self._parameters[name], value)
            changed = self._commit({name: validated_value})

        self._fire(changed)
        return True

    def _validate_value(self, param: ConfigParameter, value: Any) -> Any:
        """Validate and strictly convert value to the parameter's type.

        Raises:
            ValueError: If the value has the wrong type, is not allowed,
                or is out of range.
        """
        dt = param.data_type
        if dt == 'int':
            if isinstance(value, bool):
                raise ValueError(f"'{param.name}' must be an integer")
            if isinstance(value, int):
                pass
            elif isinstance(value, float):
                if not value.is_integer():
                    raise ValueError(f"'{param.name}' must be an integer")
                value = int(value)
            elif isinstance(value, str) and len(value) <= 64:
                try:
                    value = int(value.strip())
                except ValueError:
                    raise ValueError(f"'{param.name}' must be an integer")
            else:
                raise ValueError(f"'{param.name}' must be an integer")

        elif dt == 'float':
            if isinstance(value, bool):
                raise ValueError(f"'{param.name}' must be a number")
            if isinstance(value, (int, float)) or (
                    isinstance(value, str) and len(value) <= 64):
                try:
                    value = float(value)
                except ValueError:
                    raise ValueError(f"'{param.name}' must be a number")
            else:
                raise ValueError(f"'{param.name}' must be a number")
            if value != value or value in (float('inf'), float('-inf')):
                raise ValueError(f"'{param.name}' must be finite")

        elif dt == 'bool':
            if isinstance(value, bool):
                pass
            elif isinstance(value, int) and value in (0, 1):
                value = bool(value)
            elif isinstance(value, str) and value.strip().lower() in _BOOL_STRINGS:
                value = _BOOL_STRINGS[value.strip().lower()]
            else:
                raise ValueError(
                    f"'{param.name}' must be a boolean "
                    "(true/false/yes/no/1/0/on/off)")

        elif dt == 'str':
            if not isinstance(value, str):
                raise ValueError(f"'{param.name}' must be a string")
            if len(value) > MAX_STR_LEN:
                raise ValueError(
                    f"'{param.name}' must be at most {MAX_STR_LEN} characters")
            allowed = ALLOWED_VALUES.get(param.name)
            if allowed is not None and value not in allowed:
                raise ValueError(
                    f"'{param.name}' must be one of {sorted(allowed)}")

        # Check range
        if param.min_value is not None and value < param.min_value:
            raise ValueError(
                f"'{param.name}' must be >= {param.min_value}"
            )

        if param.max_value is not None and value > param.max_value:
            raise ValueError(
                f"'{param.name}' must be <= {param.max_value}"
            )

        return value

    def get_parameter(self, name: str) -> Optional[ConfigParameter]:
        """
        Get configuration parameter with metadata.

        Args:
            name: Parameter name

        Returns:
            ConfigParameter or None
        """
        with self._lock:
            param = self._parameters.get(name)
            return replace(param) if param is not None else None

    def list_parameters(self) -> List[ConfigParameter]:
        """
        List all configuration parameters.

        Returns:
            List of all parameters
        """
        with self._lock:
            return [replace(p) for p in self._parameters.values()]

    def reset(self, name: str) -> bool:
        """
        Reset parameter to default.

        Args:
            name: Parameter name

        Returns:
            True if reset
        """
        with self._lock:
            if name not in self._parameters:
                return False

            changed = self._commit(
                {name: self._parameters[name].default_value})

        self._fire(changed)
        return True

    def reset_all(self) -> None:
        """Reset all parameters to defaults."""
        with self._lock:
            changed = self._commit({
                n: p.default_value for n, p in self._parameters.items()
            })
        self._fire(changed)

    def reload(self) -> bool:
        """
        Reload configuration from source.

        Returns:
            True if reloaded
        """
        with self._lock:
            self._load_from_file()
        return True

    def add_parameter(self, param: ConfigParameter) -> bool:
        """
        Add a custom configuration parameter.

        Args:
            param: Parameter to add

        Returns:
            True if added
        """
        with self._lock:
            if param.name in self._parameters:
                return False

            # Save-then-commit: persist the candidate first; on IOError
            # memory is left unchanged.
            candidate = {n: p.value for n, p in self._parameters.items()}
            candidate[param.name] = param.value
            self._save_to_file(candidate)
            self._parameters[param.name] = param
            return True

    def remove_parameter(self, name: str) -> bool:
        """
        Remove a custom configuration parameter.

        Args:
            name: Parameter to remove

        Returns:
            True if removed
        """
        with self._lock:
            # Don't allow removing default parameters
            if name in [p.name for p in DEFAULT_PARAMETERS]:
                return False

            if name in self._parameters:
                candidate = {n: p.value for n, p in self._parameters.items()
                             if n != name}
                self._save_to_file(candidate)
                del self._parameters[name]
                return True

            return False

    def export_config(self) -> Dict[str, Any]:
        """
        Export current configuration as dict.

        Returns:
            Configuration dict
        """
        with self._lock:
            return {
                name: param.value
                for name, param in self._parameters.items()
            }

    def import_config(self, config: Dict[str, Any]) -> List[str]:
        """
        Import configuration from dict.

        Args:
            config: Configuration dict

        Returns:
            List of errors (empty if all successful)

        Validation is all or nothing: if any entry is unknown or invalid,
        nothing is applied and the errors are returned. A failed save
        raises IOError and leaves memory unchanged.
        """
        errors: List[str] = []
        changes: Dict[str, Any] = {}
        with self._lock:
            for name, value in config.items():
                param = self._parameters.get(name)
                if param is None:
                    errors.append(f"{name}: Unknown configuration parameter")
                    continue
                try:
                    changes[name] = self._validate_value(param, value)
                except ValueError as e:
                    errors.append(f"{name}: {e}")
            if errors:
                return errors
            changed = self._commit(changes) if changes else []
        self._fire(changed)
        return errors

    def get_restart_required(self) -> List[str]:
        """
        Get parameters that have been changed and require restart.

        Returns:
            List of parameter names requiring restart
        """
        with self._lock:
            return [
                param.name
                for param in self._parameters.values()
                if param.requires_restart and param.value != param.default_value
            ]

    def get_modified_parameters(self) -> List[ConfigParameter]:
        """
        Get parameters that have been modified from defaults.

        Returns:
            List of modified parameters
        """
        with self._lock:
            return [
                replace(param) for param in self._parameters.values()
                if param.value != param.default_value
            ]

    def describe(self, name: str) -> str:
        """
        Get human-readable description of a parameter.

        Args:
            name: Parameter name

        Returns:
            Description string
        """
        with self._lock:
            if name not in self._parameters:
                return f"Unknown parameter: {name}"

            param = self._parameters[name]
            desc = f"{param.name}: {param.description}\n"
            desc += f"  Type: {param.data_type}\n"
            desc += f"  Current: {param.value}\n"
            desc += f"  Default: {param.default_value}\n"

            if param.min_value is not None:
                desc += f"  Min: {param.min_value}\n"
            if param.max_value is not None:
                desc += f"  Max: {param.max_value}\n"

            if param.requires_restart:
                desc += "  (Requires restart)\n"

            return desc
