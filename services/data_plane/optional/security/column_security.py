# Column-Level Security and Data Masking
# Phase 9.2: Fine-grained column access and data masking

from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Set
from enum import Enum
import hashlib
import hmac
import os
import re
import secrets
import threading
import warnings
import copy as _copy

#: Environment variable holding the per-deployment HMAC key for HASH masking
#: (hex or plain text). See README "HASH masking key".
HASH_KEY_ENV = "DB_MASK_HASH_KEY"
HASH_KEY_FILE_BYTES = 32


class MaskedValue(str):
    """A masked column value: displays/compares/serializes as its mask string
    (e.g. ``"***"``) but refuses arithmetic and numeric conversion with a clear
    PermissionError, so aggregates over a masked column (SUM, AVG, window SUM,
    aggregating views) fail loudly instead of with a raw TypeError/ValueError.
    Concatenation with a plain string is still allowed (yields a plain str)."""

    __slots__ = ("column",)

    def __new__(cls, value: str, column: str = "?") -> "MaskedValue":
        obj = super().__new__(cls, value)
        obj.column = column
        return obj

    def __reduce__(self) -> Any:
        return (MaskedValue, (str(self), self.column))

    def _deny(self, *_a: Any) -> Any:
        try:
            from .context import current_principal
            p = current_principal()
            who = p.user if p is not None else "the current principal"
        except Exception:  # noqa: BLE001
            who = "the current principal"
        raise PermissionError(f"column '{self.column}' is masked for {who}")

    def __add__(self, other: Any) -> Any:
        if isinstance(other, str) and not isinstance(other, MaskedValue):
            return str(self) + other
        return self._deny()

    __radd__ = __sub__ = __rsub__ = __mul__ = __rmul__ = _deny
    __truediv__ = __rtruediv__ = __floordiv__ = __rfloordiv__ = _deny
    __mod__ = __rmod__ = __pow__ = __rpow__ = _deny
    __neg__ = __pos__ = __abs__ = __float__ = __int__ = __complex__ = _deny


class MaskingType(Enum):
    """Types of data masking."""
    NONE = "none"
    FULL = "full"  # Replace entire value
    PARTIAL = "partial"  # Mask part of value
    HASH = "hash"  # Hash the value
    NULL = "null"  # Return NULL
    REDACT = "redact"  # Show [REDACTED]
    EMAIL = "email"  # Mask email (j***@***.com)
    PHONE = "phone"  # Mask phone (***-***-1234)
    SSN = "ssn"  # Mask SSN (***-**-1234)
    CREDIT_CARD = "credit_card"  # Mask card (****-****-****-1234)
    CUSTOM = "custom"  # Custom masking function


@dataclass
class ColumnPolicy:
    """Column-level security policy.

    Defines access and masking rules for a column.
    """
    table: str
    column: str
    # Roles that can see the column unmasked
    allowed_roles: Set[str] = field(default_factory=set)
    # Roles that can see the column at all
    visible_roles: Set[str] = field(default_factory=lambda: {"*"})  # * = all
    # Masking type for unauthorized users
    masking_type: MaskingType = MaskingType.FULL
    # Custom masking function
    mask_fn: Optional[Callable[[Any], Any]] = None
    # Replacement value for FULL masking
    mask_value: Any = "***"
    enabled: bool = True

    def __post_init__(self) -> None:
        # AUD14-12: CUSTOM masking needs a function. Without one, fail CLOSED
        # by downgrading to FULL (never raw) with a warning, so persisted
        # security.json entries from before this change still load (engine
        # _sec_load and replication follower apply build policies unguarded).
        if self.masking_type == MaskingType.CUSTOM and not callable(self.mask_fn):
            import warnings
            warnings.warn(
                "ColumnPolicy: masking_type CUSTOM without a callable mask_fn; "
                "using FULL masking", RuntimeWarning, stacklevel=3)
            self.masking_type = MaskingType.FULL

    def __hash__(self):
        return hash((self.table, self.column))


class ColumnSecurity:
    """Column-Level Security and Data Masking.

    Provides fine-grained control over which columns users can see
    and how sensitive data is masked.

    Example:
        col_security = ColumnSecurity()

        # Only HR can see salary unmasked
        col_security.add_policy(ColumnPolicy(
            table="employees",
            column="salary",
            allowed_roles={"hr", "admin"},
            masking_type=MaskingType.FULL,
            mask_value="[CONFIDENTIAL]"
        ))

        # Mask SSN for non-admins
        col_security.add_policy(ColumnPolicy(
            table="employees",
            column="ssn",
            allowed_roles={"admin"},
            masking_type=MaskingType.SSN
        ))

        # Apply masking
        masked_row = col_security.mask_row("employees", row, user_roles={"user"})
    """

    def __init__(self, hash_key: Optional[bytes] = None,
                 hash_key_path: Optional[str] = None) -> None:
        """Args:
            hash_key: per-deployment secret for HASH masking (HMAC-SHA256).
            hash_key_path: file holding the key; created (0600) with a random
                key if missing, so hashes stay stable across restarts.
        Key precedence: hash_key, hash_key_path, env ``DB_MASK_HASH_KEY``,
        else a random per-instance key (with a RuntimeWarning on first HASH
        use): hashes are then not stable across restarts/instances.
        """
        self._hash_key, self._hash_key_ephemeral = self._resolve_hash_key(
            hash_key, hash_key_path)
        self._hash_key_warned = False
        self._hash_key_path = hash_key_path
        # (table, column) -> ColumnPolicy
        self._policies: Dict[tuple, ColumnPolicy] = {}
        self._lock = threading.RLock()
        # Bypass roles
        self._bypass_roles: Set[str] = {"superuser"}

    def _snapshot(self) -> Dict[tuple, ColumnPolicy]:
        """Snapshot of ``_policies`` taken under the lock (AUD27-6).

        Writers never mutate the dict in place: ``add_policy`` and
        ``remove_policy`` swap in a new dict under the lock (copy on
        write), so the reference returned here is an immutable snapshot
        and readers can iterate it while policies change, without
        ``RuntimeError: dictionary changed size during iteration``.
        """
        with self._lock:
            return self._policies

    def add_policy(self, policy: ColumnPolicy) -> None:
        """Add a column security policy.

        Args:
            policy: Column policy to add
        """
        key = (policy.table, policy.column)
        with self._lock:
            new = dict(self._policies)
            new[key] = policy
            self._policies = new

    def remove_policy(self, table: str, column: str) -> bool:
        """Remove a column security policy.

        Args:
            table: Table name
            column: Column name

        Returns:
            True if policy was removed
        """
        key = (table, column)
        with self._lock:
            if key in self._policies:
                new = dict(self._policies)
                del new[key]
                self._policies = new
                return True
        return False

    def policy_columns(self, table: str) -> Dict[str, ColumnPolicy]:
        """Copies of every policy on ``table`` keyed by column, including
        columns the catalog does not declare (undeclared document keys).

        Args:
            table: Table name

        Returns:
            Dict column -> copy of its ColumnPolicy (mutating it has no effect)
        """
        with self._lock:
            pols = self._policies
        items = [(c, pol) for (t, c), pol in pols.items() if t == table]
        return {c: _copy.copy(pol) for c, pol in items}

    def get_policy(self, table: str, column: str) -> Optional[ColumnPolicy]:
        """Get policy for a column.

        Args:
            table: Table name
            column: Column name

        Returns:
            Column policy or None
        """
        return self._snapshot().get((table, column))

    @staticmethod
    def _resolve_hash_key(hash_key: Optional[bytes],
                          hash_key_path: Optional[str]) -> tuple:
        """Return (key bytes, ephemeral flag) per the precedence in __init__."""
        if hash_key is not None:
            key = hash_key.encode() if isinstance(hash_key, str) else bytes(hash_key)
            if len(key) < 16:
                raise ValueError("hash_key must be at least 16 bytes")
            return key, False
        if hash_key_path:
            # AUD14-12-ENG: exactly HASH_KEY_FILE_BYTES raw bytes, 0600,
            # O_EXCL|O_NOFOLLOW; a corrupt/wrong-size file fails closed.
            nofollow = getattr(os, 'O_NOFOLLOW', 0)
            try:
                fd = os.open(hash_key_path, os.O_RDONLY | nofollow)
            except FileNotFoundError:
                if os.path.islink(hash_key_path):
                    raise ValueError(f"hash key path {hash_key_path} is a symlink")
                key = secrets.token_bytes(HASH_KEY_FILE_BYTES)
                fd = os.open(hash_key_path,
                             os.O_WRONLY | os.O_CREAT | os.O_EXCL | nofollow, 0o600)
                with os.fdopen(fd, 'wb') as f:
                    f.write(key)
                    f.flush()
                    os.fsync(f.fileno())
                return key, False
            except OSError as exc:
                raise ValueError(f"hash key file {hash_key_path} unreadable: {exc}") from None
            with os.fdopen(fd, 'rb') as f:
                key = f.read(HASH_KEY_FILE_BYTES + 1)
            if len(key) != HASH_KEY_FILE_BYTES:
                raise ValueError(f"hash key file {hash_key_path} is corrupt "
                                 f"(expected {HASH_KEY_FILE_BYTES} bytes)")
            return key, False
        env = os.environ.get(HASH_KEY_ENV)
        if env:
            if len(env) < 16:
                raise ValueError(f"{HASH_KEY_ENV} must be at least 16 characters")
            return env.encode(), False
        return secrets.token_bytes(32), True

    def set_hash_key(self, key: bytes, persist: bool = False) -> None:
        """Set the HASH masking HMAC key (>= 16 bytes).

        With ``persist`` and a ``hash_key_path``, the key (which must then be
        HASH_KEY_FILE_BYTES long) atomically replaces the key file (0600).
        """
        new_key, eph = self._resolve_hash_key(key, None)
        if persist and self._hash_key_path:
            if len(new_key) != HASH_KEY_FILE_BYTES:
                raise ValueError(f"persisted hash key must be {HASH_KEY_FILE_BYTES} bytes")
            if new_key != self._hash_key:
                tmp = f"{self._hash_key_path}.tmp.{os.getpid()}.{secrets.token_hex(4)}"
                fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL
                             | getattr(os, 'O_NOFOLLOW', 0), 0o600)
                try:
                    with os.fdopen(fd, 'wb') as fh:
                        fh.write(new_key)
                        fh.flush()
                        os.fsync(fh.fileno())
                    os.replace(tmp, self._hash_key_path)
                except BaseException:
                    try:
                        os.unlink(tmp)
                    except OSError:
                        pass
                    raise
        self._hash_key, self._hash_key_ephemeral = new_key, eph

    def export_hash_key(self) -> bytes:
        """Return the current HASH masking key (trusted callers: replication)."""
        return self._hash_key

    def _hash_mask(self, value: Any) -> str:
        """HMAC-SHA256(key, str(value)) hex truncated to 16 chars (AUD14-12)."""
        if self._hash_key_ephemeral and not self._hash_key_warned:
            self._hash_key_warned = True
            warnings.warn(
                f"HASH masking uses a random per-process key; set {HASH_KEY_ENV} "
                "or pass hash_key/hash_key_path for stable hashes", RuntimeWarning,
                stacklevel=3)
        return hmac.new(self._hash_key, str(value).encode(),
                        hashlib.sha256).hexdigest()[:16]

    def add_bypass_role(self, role: str) -> None:
        """Add a role that bypasses column security."""
        self._bypass_roles.add(role)

    def column_access(self, policy: Optional[ColumnPolicy], roles: Set[str]) -> str:
        """Single visibility decision used by masking and metadata (SEC-VIS).

        Returns 'raw', 'masked' or 'hidden'. Order: no/disabled policy -> raw;
        bypass role -> raw; allowed role -> raw; not in visible_roles and no
        '*' -> hidden; else masked.
        """
        if policy is None or not policy.enabled:
            return "raw"
        roles = set(roles or ())
        if self._bypass_roles & roles:
            return "raw"
        if policy.allowed_roles & roles:
            return "raw"
        if "*" not in policy.visible_roles and not (policy.visible_roles & roles):
            return "hidden"
        return "masked"

    def mask_value(
        self,
        value: Any,
        policy: ColumnPolicy,
        user_roles: Set[str]
    ) -> Any:
        """Mask a single value according to policy.

        Args:
            value: Original value
            policy: Column policy
            user_roles: User's roles

        Returns:
            Masked value
        """
        access = self.column_access(policy, user_roles)
        if access == "raw":
            return value
        if access == "hidden":
            return None  # Column not visible

        # Apply masking; string masks become MaskedValue (P3: aggregates
        # over a masked column raise PermissionError, not TypeError).
        masked = self._apply_masking(value, policy)
        if isinstance(masked, str) and not isinstance(masked, MaskedValue):
            masked = MaskedValue(masked, policy.column)
        return masked

    def _apply_masking(self, value: Any, policy: ColumnPolicy) -> Any:
        """Apply masking to a value.

        Args:
            value: Original value
            policy: Column policy

        Returns:
            Masked value
        """
        if value is None:
            return None

        masking_type = policy.masking_type

        if masking_type == MaskingType.NONE:
            # AUD14-12: NONE applies only to allowed roles (who get 'raw'
            # before reaching here); a non-allowed role must never see the
            # raw value, so NONE masks like FULL.
            return policy.mask_value

        elif masking_type == MaskingType.FULL:
            return policy.mask_value

        elif masking_type == MaskingType.NULL:
            return None

        elif masking_type == MaskingType.REDACT:
            return "[REDACTED]"

        elif masking_type == MaskingType.HASH:
            return self._hash_mask(value)

        elif masking_type == MaskingType.PARTIAL:
            s = str(value)
            if len(s) <= 2:
                return "*" * len(s)
            return s[0] + "*" * (len(s) - 2) + s[-1]

        elif masking_type == MaskingType.EMAIL:
            return self._mask_email(str(value))

        elif masking_type == MaskingType.PHONE:
            return self._mask_phone(str(value))

        elif masking_type == MaskingType.SSN:
            return self._mask_ssn(str(value))

        elif masking_type == MaskingType.CREDIT_CARD:
            return self._mask_credit_card(str(value))

        elif masking_type == MaskingType.CUSTOM:
            if not callable(policy.mask_fn):  # mutated after creation: fail closed
                return policy.mask_value
            return policy.mask_fn(value)

        return policy.mask_value

    def _mask_email(self, email: str) -> str:
        """Mask an email address."""
        if "@" not in email:
            return "***@***"
        local, domain = email.rsplit("@", 1)
        if len(local) > 1:
            masked_local = local[0] + "***"
        else:
            masked_local = "***"

        domain_parts = domain.split(".")
        if len(domain_parts) >= 2:
            masked_domain = "***." + domain_parts[-1]
        else:
            masked_domain = "***"

        return f"{masked_local}@{masked_domain}"

    def _mask_phone(self, phone: str) -> str:
        """Mask a phone number, keeping last 4 digits."""
        digits = re.sub(r'\D', '', phone)
        if len(digits) < 4:
            return "***"
        return "***-***-" + digits[-4:]

    def _mask_ssn(self, ssn: str) -> str:
        """Mask an SSN, keeping last 4 digits."""
        digits = re.sub(r'\D', '', ssn)
        if len(digits) < 4:
            return "***-**-****"
        return "***-**-" + digits[-4:]

    def _mask_credit_card(self, card: str) -> str:
        """Mask a credit card number, keeping last 4 digits."""
        digits = re.sub(r'\D', '', card)
        if len(digits) < 4:
            return "****-****-****-****"
        return "****-****-****-" + digits[-4:]

    def mask_row(
        self,
        table: str,
        row: Dict[str, Any],
        user_roles: Set[str]
    ) -> Dict[str, Any]:
        """Mask sensitive columns in a row.

        Args:
            table: Table name
            row: Row data
            user_roles: User's roles

        Returns:
            Row with masked values; hidden columns are omitted (hidden ==
            missing, AUD14-12), never returned as None.
        """
        result = {}
        pols = self._snapshot()

        for column, value in row.items():
            policy = pols.get((table, column))
            if policy:
                if self.column_access(policy, user_roles) == "hidden":
                    continue
                result[column] = self.mask_value(value, policy, user_roles)
            else:
                result[column] = value

        return result

    def mask_rows(
        self,
        table: str,
        rows: List[Dict[str, Any]],
        user_roles: Set[str]
    ) -> List[Dict[str, Any]]:
        """Mask sensitive columns in multiple rows.

        Args:
            table: Table name
            rows: List of rows
            user_roles: User's roles

        Returns:
            Rows with masked values
        """
        return [self.mask_row(table, row, user_roles) for row in rows]

    def get_visible_columns(
        self,
        table: str,
        all_columns: List[str],
        user_roles: Set[str]
    ) -> List[str]:
        """Get columns visible to user.

        Args:
            table: Table name
            all_columns: All column names
            user_roles: User's roles

        Returns:
            List of visible column names
        """
        pols = self._snapshot()
        return [c for c in all_columns
                if self.column_access(pols.get((table, c)), user_roles) != "hidden"]

    def get_policies_for_table(self, table: str) -> List[ColumnPolicy]:
        """Get all column policies for a table.

        Args:
            table: Table name

        Returns:
            List of column policies
        """
        return [
            policy for (t, _), policy in self._snapshot().items()
            if t == table
        ]

    def list_protected_tables(self) -> List[str]:
        """List tables with column security policies.

        Returns:
            List of table names
        """
        return list(set(t for t, _ in self._snapshot().keys()))

    def get_stats(self) -> Dict[str, Any]:
        """Get column security statistics.

        Returns:
            Statistics dict
        """
        pols = self._snapshot()
        tables = set(t for t, _ in pols.keys())
        masking_types = {}
        for policy in pols.values():
            mt = policy.masking_type.value
            masking_types[mt] = masking_types.get(mt, 0) + 1

        return {
            "protected_tables": len(tables),
            "total_policies": len(pols),
            "enabled_policies": sum(1 for p in pols.values() if p.enabled),
            "masking_types": masking_types,
            "bypass_roles": len(self._bypass_roles),
        }


# Common policy builders
def sensitive_column_policy(
    table: str,
    column: str,
    admin_only: bool = True
) -> ColumnPolicy:
    """Create a policy for a sensitive column.

    Args:
        table: Table name
        column: Column name
        admin_only: If True, only admin can see unmasked

    Returns:
        Column policy
    """
    return ColumnPolicy(
        table=table,
        column=column,
        allowed_roles={"admin"} if admin_only else {"admin", "manager"},
        masking_type=MaskingType.REDACT,
    )


def pii_email_policy(table: str, column: str = "email") -> ColumnPolicy:
    """Create a policy for email PII.

    Args:
        table: Table name
        column: Email column name

    Returns:
        Column policy with email masking
    """
    return ColumnPolicy(
        table=table,
        column=column,
        allowed_roles={"admin", "support"},
        masking_type=MaskingType.EMAIL,
    )


def pii_ssn_policy(table: str, column: str = "ssn") -> ColumnPolicy:
    """Create a policy for SSN PII.

    Args:
        table: Table name
        column: SSN column name

    Returns:
        Column policy with SSN masking
    """
    return ColumnPolicy(
        table=table,
        column=column,
        allowed_roles={"admin"},
        masking_type=MaskingType.SSN,
    )


def salary_policy(table: str, column: str = "salary") -> ColumnPolicy:
    """Create a policy for salary data.

    Args:
        table: Table name
        column: Salary column name

    Returns:
        Column policy hiding salary
    """
    return ColumnPolicy(
        table=table,
        column=column,
        allowed_roles={"admin", "hr"},
        masking_type=MaskingType.FULL,
        mask_value="[CONFIDENTIAL]",
    )
