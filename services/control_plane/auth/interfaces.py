"""Auth Service Interface Definitions."""

from abc import ABC, abstractmethod
from typing import Dict, List, Optional, Any
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum


class AuthMethod(Enum):
    """Supported authentication methods."""
    API_KEY = "api_key"
    TOKEN = "token"
    BASIC = "basic"
    JWT = "jwt"
    OAUTH = "oauth"
    LDAP = "ldap"
    SAML = "saml"


class MFAType(Enum):
    """Supported multi-factor authentication types."""
    TOTP = "totp"


class Role(Enum):
    """User roles for RBAC."""
    ADMIN = "admin"
    USER = "user"
    READONLY = "readonly"
    SERVICE = "service"


@dataclass
class Credential:
    """User credential information."""
    user_id: str
    auth_method: AuthMethod
    # AUD7-7: never shown by repr()/str() (salt and PBKDF2 hash).
    credential_hash: str = field(repr=False)
    roles: List[Role]
    tenant_id: Optional[str] = None
    created_at: datetime = None
    expires_at: Optional[datetime] = None
    metadata: Dict[str, Any] = None

    def __post_init__(self):
        if self.created_at is None:
            self.created_at = datetime.utcnow()
        if self.metadata is None:
            self.metadata = {}


@dataclass
class Token:
    """Authentication token."""
    # AUD7-7: the token id is the bearer secret; keep it out of repr()/str().
    token_id: str = field(repr=False)
    user_id: str
    roles: List[Role]
    tenant_id: Optional[str] = None
    issued_at: datetime = None
    expires_at: Optional[datetime] = None
    # AUD7-7: metadata can carry the signed JWT (generate_jwt), so hide it.
    metadata: Dict[str, Any] = field(default=None, repr=False)

    def __post_init__(self):
        if self.issued_at is None:
            self.issued_at = datetime.utcnow()
        if self.metadata is None:
            self.metadata = {}

    def is_expired(self) -> bool:
        """Check if token has expired."""
        if self.expires_at is None:
            return False
        return datetime.utcnow() > self.expires_at


@dataclass
class Permission:
    """Permission definition."""
    resource: str  # e.g., "table:users", "database:mydb"
    action: str  # e.g., "read", "write", "delete"
    conditions: Dict[str, Any] = None

    def __post_init__(self):
        if self.conditions is None:
            self.conditions = {}


@dataclass
class OAuthProviderConfig:
    """OAuth/OIDC provider configuration."""
    provider_name: str
    client_id: str
    client_secret: str = field(repr=False)  # AUD7-7
    discovery_url: str
    registered_at: datetime = None
    metadata: Dict[str, Any] = None

    def __post_init__(self):
        if self.registered_at is None:
            self.registered_at = datetime.utcnow()
        if self.metadata is None:
            self.metadata = {}


@dataclass
class MFAConfig:
    """Multi-factor authentication configuration for a user."""
    user_id: str
    mfa_type: MFAType
    secret: str = field(repr=False)  # AUD7-7: TOTP seed
    enabled: bool = True
    created_at: datetime = None
    metadata: Dict[str, Any] = None

    def __post_init__(self):
        if self.created_at is None:
            self.created_at = datetime.utcnow()
        if self.metadata is None:
            self.metadata = {}


@dataclass
class LDAPServerConfig:
    """LDAP server configuration."""
    server_url: str
    base_dn: str
    bind_dn: str
    registered_at: datetime = None
    metadata: Dict[str, Any] = None

    def __post_init__(self):
        if self.registered_at is None:
            self.registered_at = datetime.utcnow()
        if self.metadata is None:
            self.metadata = {}


@dataclass
class LDAPUser:
    """Pre-registered LDAP user for simulation (NON-PRODUCTION, AUD7-8).

    The password is held in plaintext in memory; it is never shown by repr().
    """
    username: str
    password: str = field(repr=False)  # AUD7-7
    groups: List[str]
    registered_at: datetime = None

    def __post_init__(self):
        if self.registered_at is None:
            self.registered_at = datetime.utcnow()


@dataclass
class SAMLProviderConfig:
    """SAML Identity Provider configuration."""
    provider_name: str
    metadata_url: str
    entity_id: str
    registered_at: datetime = None
    metadata: Dict[str, Any] = None

    def __post_init__(self):
        if self.registered_at is None:
            self.registered_at = datetime.utcnow()
        if self.metadata is None:
            self.metadata = {}


@dataclass
class SAMLResponse:
    """Pre-registered SAML response for simulation."""
    provider_name: str
    response_id: str = field(repr=False)
    user_id: str
    registered_at: datetime = None

    def __post_init__(self):
        if self.registered_at is None:
            self.registered_at = datetime.utcnow()


class IAuthService(ABC):
    """Interface for authentication and authorization service."""

    @abstractmethod
    def create_user(
        self,
        user_id: str,
        password: str,
        roles: List[Role],
        tenant_id: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None
    ) -> Credential:
        """Create a new user with credentials."""
        pass

    @abstractmethod
    def authenticate(
        self,
        user_id: str,
        credential: str,
        auth_method: AuthMethod = AuthMethod.API_KEY,
        mfa_code: Optional[str] = None
    ) -> Optional[Token]:
        """Authenticate a user and return a token if successful.

        When the user has MFA enabled, a valid unused ``mfa_code`` is
        required; without it no token is issued (None).
        """
        pass

    @abstractmethod
    def validate_token(self, token_id: str) -> Optional[Token]:
        """Validate a token and return token info if valid."""
        pass

    @abstractmethod
    def revoke_token(self, token_id: str) -> bool:
        """Revoke a token."""
        pass

    @abstractmethod
    def authorize(
        self,
        user_id: str,
        permission: Permission,
        tenant_id: Optional[str] = None
    ) -> bool:
        """Check if user has permission to perform an action."""
        pass

    @abstractmethod
    def add_role(self, user_id: str, role: Role, actor_id: Optional[str] = None) -> bool:
        """Add a role to a user. actor_id must hold Role.ADMIN (PermissionError)."""
        pass

    @abstractmethod
    def remove_role(self, user_id: str, role: Role, actor_id: Optional[str] = None) -> bool:
        """Remove a role from a user. actor_id must hold Role.ADMIN (PermissionError)."""
        pass

    @abstractmethod
    def get_user_roles(self, user_id: str) -> List[Role]:
        """Get all roles for a user."""
        pass

    @abstractmethod
    def delete_user(self, user_id: str, actor_id: Optional[str] = None) -> bool:
        """Delete a user and all their credentials."""
        pass

    @abstractmethod
    def change_password(self, user_id: str, old_password: str, new_password: str) -> bool:
        """Change user password."""
        pass

    # OAuth/OIDC methods

    @abstractmethod
    def register_oauth_provider(
        self,
        provider_name: str,
        client_id: str,
        client_secret: str,
        discovery_url: str
    ) -> OAuthProviderConfig:
        """Register an OAuth/OIDC provider.

        Args:
            provider_name: Unique name for the provider (e.g., 'google', 'github').
            client_id: OAuth client ID.
            client_secret: OAuth client secret.
            discovery_url: OIDC discovery URL.

        Returns:
            The registered provider configuration.
        """
        pass

    @abstractmethod
    def authenticate_oauth(
        self,
        provider: str,
        authorization_code: str
    ) -> Optional[Token]:
        """Authenticate a user via OAuth/OIDC provider.

        Args:
            provider: Name of the registered OAuth provider.
            authorization_code: Authorization code from the provider.

        Returns:
            Token if authentication succeeds, None otherwise.
        """
        pass

    # Multi-factor authentication methods

    @abstractmethod
    def enable_mfa(
        self,
        user_id: str,
        mfa_type: str = 'totp'
    ) -> MFAConfig:
        """Enable multi-factor authentication for a user.

        Args:
            user_id: The user to enable MFA for.
            mfa_type: Type of MFA (default: 'totp').

        Returns:
            MFA configuration including the secret.

        Raises:
            ValueError: If user does not exist or MFA is already enabled.
        """
        pass

    @abstractmethod
    def verify_mfa(self, user_id: str, code: str) -> bool:
        """Verify a multi-factor authentication code.

        Args:
            user_id: The user to verify MFA for.
            code: The MFA code to verify.

        Returns:
            True if the code is valid, False otherwise.
        """
        pass

    @abstractmethod
    def disable_mfa(self, user_id: str) -> bool:
        """Disable multi-factor authentication for a user.

        Args:
            user_id: The user to disable MFA for.

        Returns:
            True if MFA was disabled, False if user not found or MFA not enabled.
        """
        pass

    # Token management methods

    @abstractmethod
    def refresh_token(self, token_id: str) -> Optional[Token]:
        """Refresh an existing token, issuing a new one.

        Args:
            token_id: The token to refresh.

        Returns:
            A new Token if the original is valid, None otherwise.
        """
        pass

    # LDAP methods

    @abstractmethod
    def register_ldap_server(
        self,
        server_url: str,
        base_dn: str,
        bind_dn: str
    ) -> 'LDAPServerConfig':
        """Register an LDAP server configuration.

        Args:
            server_url: LDAP server URL (e.g., 'ldap://ldap.example.com:389').
            base_dn: Base distinguished name for searches.
            bind_dn: Bind distinguished name for authentication.

        Returns:
            The registered LDAP server configuration.
        """
        pass

    @abstractmethod
    def register_ldap_user(
        self,
        username: str,
        password: str,
        groups: Optional[List[str]] = None
    ) -> 'LDAPUser':
        """Pre-register an LDAP user for testing/simulation.

        Args:
            username: LDAP username.
            password: LDAP password.
            groups: List of LDAP groups the user belongs to.

        Returns:
            The registered LDAP user.
        """
        pass

    @abstractmethod
    def authenticate_ldap(
        self,
        username: str,
        password: str,
        mfa_code: Optional[str] = None
    ) -> Optional[Token]:
        """Authenticate a user via LDAP.

        Args:
            username: LDAP username.
            password: LDAP password.

        Returns:
            Token if authentication succeeds, None otherwise.
        """
        pass

    # SAML methods

    @abstractmethod
    def register_saml_provider(
        self,
        provider_name: str,
        metadata_url: str,
        entity_id: str
    ) -> 'SAMLProviderConfig':
        """Register a SAML Identity Provider.

        Args:
            provider_name: Unique name for the SAML provider.
            metadata_url: URL to the IdP metadata.
            entity_id: SAML entity ID.

        Returns:
            The registered SAML provider configuration.
        """
        pass

    @abstractmethod
    def register_saml_response(
        self,
        provider_name: str,
        response_id: str,
        user_id: str
    ) -> 'SAMLResponse':
        """Pre-register an expected SAML response for testing/simulation.

        Args:
            provider_name: Name of the registered SAML provider.
            response_id: The SAML response ID to accept.
            user_id: The user_id to associate with this response.

        Returns:
            The registered SAML response.
        """
        pass

    @abstractmethod
    def authenticate_saml(
        self,
        provider_name: str,
        saml_response: str
    ) -> Optional[Token]:
        """Authenticate a user via SAML.

        Args:
            provider_name: Name of the registered SAML provider.
            saml_response: SAML response ID from the IdP.

        Returns:
            Token if authentication succeeds, None otherwise.
        """
        pass
