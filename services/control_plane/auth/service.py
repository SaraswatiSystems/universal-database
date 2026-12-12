"""Auth Service Implementation."""

import copy
import logging
import hashlib
import hmac
import math
import json
import secrets
import struct
import threading
import time
import uuid
import warnings
from contextlib import contextmanager
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any

PBKDF2_ITERATIONS = 600_000
"""PBKDF2-SHA256 iteration count for new hashes (OWASP 2023 guidance)."""

_LEGACY_PBKDF2_ITERATIONS = 100_000
"""Iteration count of pre-2026-11-09 hashes (no ``pbkdf2$`` prefix); such
hashes are verified with this count and rehashed on the next login."""

from services.network.server.auth_limiter import AuthFailureLimiter

_RESERVED_JWT_CLAIMS = frozenset({"jti", "iat", "roles", "sub", "exp", "tv"})

MFA_CHALLENGE_TTL_S = 300.0
"""Lifetime of an MFA-pending login challenge (``begin_login``)."""

_MAX_JWT_LEN = 8192

from .persistence import (  # noqa: F401
    AuthStateStore, AuthStateCorruptError, AuthDurabilityUncertainError,
)
from .interfaces import (
    IAuthService,
    AuthMethod,
    MFAType,
    Role,
    Credential,
    Token,
    Permission,
    OAuthProviderConfig,
    MFAConfig,
    LDAPServerConfig,
    LDAPUser,
    SAMLProviderConfig,
    SAMLResponse
)


_logger = logging.getLogger(__name__)

class AuthService(IAuthService):
    """
    Authentication and authorization service.

    Provides user management, authentication, and role-based access control (RBAC).
    Supports multiple authentication methods and tenant isolation.
    """

    def __init__(self, token_ttl_hours: int = 24, jwt_secret: Optional[str] = None,
                 limiter: Optional[AuthFailureLimiter] = None,
                 data_dir: Optional[str] = None):
        """
        Initialize auth service.

        Args:
            token_ttl_hours: Time-to-live for tokens in hours
            jwt_secret: Secret key for JWT HMAC-SHA256 signing. Auto-generated if None.
            limiter: Failure limiter (per-user lockout with doubling cooldown).
                Defaults to ``AuthFailureLimiter()`` (5 failures / 15 min).
            data_dir: AUD7-6-ENG opt-in persistence directory. None (default)
                keeps everything in memory and writes nothing. When set,
                users (hashes only), MFA seeds (encrypted), token epochs, the
                revocation list and the JWT secret are loaded from and saved
                to ``data_dir`` (see ``persistence.py``).

        Raises:
            AuthStateCorruptError: the persisted state is corrupt or tampered.
        """
        # AUD7-4: per-user failure lockout shared by password, MFA and LDAP
        # paths (separate key namespaces). A locked attempt answers exactly
        # like a wrong credential, so the lockout is no oracle.
        self._limiter = limiter if limiter is not None else AuthFailureLimiter()
        self._dummy_hash: Optional[str] = None
        self._lock = threading.RLock()
        # AUD7-2: per-user token epoch. Bumped by delete_user,
        # change_password and role changes; JWTs carry it as ``tv`` and are
        # rejected when it is stale. Never reset (survives delete/recreate).
        self._token_epoch: Dict[str, int] = {}
        # AUD7-5: last accepted TOTP time step per user (replay guard) and
        # MFA-pending login challenges: challenge_id -> (user_id, method, deadline).
        self._mfa_last_step: Dict[str, int] = {}
        self._mfa_challenges: Dict[str, tuple] = {}
        self.credentials: Dict[str, Credential] = {}  # user_id -> Credential
        self.tokens: Dict[str, Token] = {}  # token_id -> Token
        # AUD7-6-F2: token_id -> the user's token epoch captured before the
        # credential check that issued it. validate_token refuses a token
        # whose epoch is no longer current.
        self._token_tv: Dict[str, int] = {}
        self.token_ttl_hours = token_ttl_hours

        # JWT signing key (HMAC-SHA256)
        self._jwt_secret: str = jwt_secret or secrets.token_hex(32)

        # Permission cache: user_id -> set of (resource, action) tuples
        self.permission_cache: Dict[str, set] = {}

        # Revoked tokens
        self.revoked_tokens: set = set()

        # OAuth/OIDC providers: provider_name -> OAuthProviderConfig
        self._oauth_providers: Dict[str, OAuthProviderConfig] = {}

        # OAuth expected tokens: provider_name -> {authorization_code -> user_id}
        self._oauth_expected_tokens: Dict[str, Dict[str, str]] = {}

        # MFA configurations: user_id -> MFAConfig
        self._mfa_configs: Dict[str, MFAConfig] = {}

        # TOTP settings
        self._totp_period: int = 30  # seconds
        self._totp_digits: int = 6

        # LDAP configuration
        self._ldap_server: Optional[LDAPServerConfig] = None
        self._ldap_users: Dict[str, LDAPUser] = {}  # username -> LDAPUser

        # SAML providers: provider_name -> SAMLProviderConfig
        self._saml_providers: Dict[str, SAMLProviderConfig] = {}

        # SAML expected responses: provider_name -> {response_id -> user_id}
        self._saml_expected_responses: Dict[str, Dict[str, str]] = {}

        # Explicit LDAP group -> Role allowlist. Group names are NEVER mapped
        # to ADMIN implicitly; an operator must configure it here.
        self.ldap_group_role_map: Dict[str, Role] = {}

        # Audit trail of privileged account changes (role/user mutations).
        self.audit_log: List[Dict[str, Any]] = []

        # AUD7-6: expired tokens are reaped every TOKEN_REAP_INTERVAL issues
        # (and on demand via reap_expired_tokens()), so self.tokens stays bounded
        # by the live tokens instead of growing forever.
        self._issues_since_reap = 0
        # revoked id -> token expiry; once the token (and its JWT ``exp``) is
        # past expiry plus a grace period the revocation entry is dropped.
        self._revoked_expiry: Dict[str, datetime] = {}

        # AUD7-6-ENG: opt-in persistence (fail closed on a bad file).
        self._store: Optional[AuthStateStore] = None
        self._mut_depth = 0
        self._mut_dirty = False
        if data_dir is not None:
            self._store = AuthStateStore(data_dir)
            body = self._store.load()
            if body is not None:
                self._apply_state(body, explicit_secret=jwt_secret)
            with self._lock:
                self._write_state_locked()

    # ──────────────────────────────────────────────
    # AUD7-6-ENG persistence
    # ──────────────────────────────────────────────

    def _save_state_locked(self) -> None:
        """Mark the durable state changed inside a ``_mutation()`` (AUD7-6-ENG r2).

        The outermost ``_mutation()`` writes once on exit. Outside a mutation
        this writes immediately (only the constructor does that).
        """
        if self._store is None:
            return
        if self._mut_depth > 0:
            self._mut_dirty = True
            return
        self._write_state_locked()

    @staticmethod
    def _obj_snap(o: Any) -> Dict[str, Any]:
        # AUD7-6-ENG r3: deep copy so nested metadata is restored too.
        return copy.deepcopy(dict(o.__dict__))

    def _snapshot_locked(self) -> Dict[str, Any]:
        return {
            "credentials": {u: (c, self._obj_snap(c)) for u, c in self.credentials.items()},
            "mfa": {u: (m, self._obj_snap(m)) for u, m in self._mfa_configs.items()},
            "mfa_last_step": dict(self._mfa_last_step),
            "token_epoch": dict(self._token_epoch),
            "revoked_tokens": set(self.revoked_tokens),
            "revoked_expiry": dict(self._revoked_expiry),
            "tokens": dict(self.tokens),
            "token_tv": dict(self._token_tv),
            "jwt_secret": self._jwt_secret,
        }

    def _restore_locked(self, snap: Dict[str, Any]) -> None:
        for _, (o, d) in snap["credentials"].items():
            o.__dict__.clear(); o.__dict__.update(d)
        for _, (o, d) in snap["mfa"].items():
            o.__dict__.clear(); o.__dict__.update(d)
        self.credentials.clear()
        self.credentials.update({u: o for u, (o, _) in snap["credentials"].items()})
        self._mfa_configs.clear()
        self._mfa_configs.update({u: o for u, (o, _) in snap["mfa"].items()})
        for attr, key in (("_mfa_last_step", "mfa_last_step"),
                          ("_token_epoch", "token_epoch"),
                          ("_revoked_expiry", "revoked_expiry"),
                          ("tokens", "tokens"), ("_token_tv", "token_tv")):
            cur = getattr(self, attr)
            cur.clear(); cur.update(snap[key])
        self.revoked_tokens.clear()
        self.revoked_tokens.update(snap["revoked_tokens"])
        self._jwt_secret = snap["jwt_secret"]
        self._permission_cache_clear()

    def _permission_cache_clear(self) -> None:
        cache = getattr(self, "permission_cache", None)
        if isinstance(cache, dict):
            cache.clear()

    @contextmanager
    def _mutation(self):
        """One logical mutation = at most ONE atomic save (AUD7-6-ENG r2).

        Holds ``self._lock``. The outermost level snapshots the durable state
        first; on any exception (including a failed save) memory is restored
        to the snapshot, which equals the on-disk state, and the error
        propagates. Exception (r3): if the new state was already renamed into
        place and only the dir fsync failed, memory KEEPS the new state (it
        matches disk) and ``AuthDurabilityUncertainError`` propagates.
        Nested mutations join the outer one.
        """
        with self._lock:
            if self._store is None or self._mut_depth > 0:
                self._mut_depth += 1
                try:
                    yield
                finally:
                    self._mut_depth -= 1
                return
            snap = self._snapshot_locked()
            self._mut_depth = 1
            self._mut_dirty = False
            try:
                yield
                if self._mut_dirty:
                    self._write_state_locked()
            except AuthDurabilityUncertainError:
                raise  # published: memory == disk, keep the new state
            except BaseException:
                self._restore_locked(snap)
                raise
            finally:
                self._mut_depth = 0
                self._mut_dirty = False

    def _write_state_locked(self) -> None:
        """Write the durable state now; caller holds ``self._lock``."""
        if self._store is None:
            return
        st = self._store
        users = {}
        for uid, c in self.credentials.items():
            users[uid] = {
                "auth_method": c.auth_method.value,
                "hash": c.credential_hash,
                "roles": [r.value for r in c.roles],
                "tenant_id": c.tenant_id,
                "created_at": c.created_at.isoformat() if c.created_at else None,
                "expires_at": c.expires_at.isoformat() if c.expires_at else None,
                "metadata": c.metadata,
            }
        mfa = {uid: {"type": m.mfa_type.value, "seed": st.seal(m.secret),
                     "enabled": m.enabled,
                     "created_at": m.created_at.isoformat() if m.created_at else None}
               for uid, m in self._mfa_configs.items()}
        body = {
            "users": users,
            "mfa": mfa,
            "mfa_last_step": dict(self._mfa_last_step),
            "token_epoch": dict(self._token_epoch),
            "revoked": {tid: (self._revoked_expiry[tid].isoformat()
                              if tid in self._revoked_expiry else None)
                        for tid in self.revoked_tokens},
            "jwt_secret": st.seal(self._jwt_secret),
        }
        st.save(body)

    def _apply_state(self, body: Dict[str, Any],
                     explicit_secret: Optional[str]) -> None:
        """Load a verified state body; any malformed entry raises (fail closed)."""
        def dt(v: Any) -> Optional[datetime]:
            return datetime.fromisoformat(v) if v is not None else None
        try:
            creds = {}
            for uid, u in body["users"].items():
                creds[uid] = Credential(
                    user_id=uid, auth_method=AuthMethod(u["auth_method"]),
                    credential_hash=u["hash"], roles=[Role(r) for r in u["roles"]],
                    tenant_id=u["tenant_id"], created_at=dt(u["created_at"]),
                    expires_at=dt(u["expires_at"]), metadata=dict(u["metadata"] or {}))
            mfa = {}
            for uid, m in body["mfa"].items():
                mfa[uid] = MFAConfig(user_id=uid, mfa_type=MFAType(m["type"]),
                                     secret=self._store.unseal(m["seed"]),
                                     enabled=bool(m["enabled"]),
                                     created_at=dt(m["created_at"]))
            last = {str(k): int(v) for k, v in body["mfa_last_step"].items()}
            epochs = {str(k): int(v) for k, v in body["token_epoch"].items()}
            revoked = {str(k): dt(v) for k, v in body["revoked"].items()}
            secret = self._store.unseal(body["jwt_secret"])
        except AuthStateCorruptError:
            raise
        except (KeyError, TypeError, ValueError, AttributeError) as e:
            raise AuthStateCorruptError(
                f"auth state entry malformed ({type(e).__name__})") from None
        with self._lock:
            self.credentials = creds
            self._mfa_configs = mfa
            self._mfa_last_step = last
            self._token_epoch = epochs
            self.revoked_tokens = set(revoked)
            self._revoked_expiry = {k: v for k, v in revoked.items() if v is not None}
            if explicit_secret is None:
                self._jwt_secret = secret

    def _hash_password(self, password: str, salt: Optional[str] = None,
                       iterations: int = PBKDF2_ITERATIONS) -> tuple[str, str]:
        """Hash a password with PBKDF2-SHA256.

        Returns (hash_hex, salt). Callers store ``f"{salt}:{hash}"``. New salts
        embed the work factor as ``pbkdf2$<iters>$<16-byte hex salt>``.
        """
        if salt is None:
            salt = f"pbkdf2${iterations}${secrets.token_hex(16)}"
        raw_salt = salt
        if salt.startswith("pbkdf2$"):
            _, iter_s, raw_salt = salt.split("$", 2)
            iterations = int(iter_s)
        pwd_hash = hashlib.pbkdf2_hmac(
            'sha256',
            password.encode('utf-8'),
            raw_salt.encode('utf-8'),
            iterations
        ).hex()

        return pwd_hash, salt

    @staticmethod
    def _needs_rehash(stored_hash: str) -> bool:
        """True if the stored hash uses an outdated format/work factor."""
        return not stored_hash.startswith(f"pbkdf2${PBKDF2_ITERATIONS}$")

    def _verify_password(self, password: str, stored_hash: str) -> bool:
        """Verify a password against a stored ``salt:hash`` (constant time)."""
        try:
            if ':' not in stored_hash:
                return False

            salt, pwd_hash = stored_hash.rsplit(':', 1)
            computed_hash, _ = self._hash_password(
                password, salt, _LEGACY_PBKDF2_ITERATIONS)
            return hmac.compare_digest(computed_hash, pwd_hash)
        except Exception:
            return False

    def _rehash_if_needed(self, user_id: str, password: str) -> None:
        """Upgrade a legacy hash after a successful password verification."""
        with self._lock:
            cred = self.credentials.get(user_id)
            seen = cred.credential_hash if cred is not None else None
        if cred is None or not self._needs_rehash(seen):
            return
        pwd_hash, salt = self._hash_password(password)  # slow, no lock
        # AUD7-6-F3: assign only if the credential is still the one verified;
        # a racing change_password/delete_user wins and this hash is dropped.
        with self._mutation():
            if (self.credentials.get(user_id) is cred
                    and cred.credential_hash == seen):
                cred.credential_hash = f"{salt}:{pwd_hash}"
                self._save_state_locked()

    def _audit(self, action: str, actor_id: Optional[str], target: str,
               **details: Any) -> None:
        """Record a privileged account change."""
        self.audit_log.append({
            "timestamp": datetime.utcnow().isoformat(),
            "action": action,
            "actor": actor_id,
            "target": target,
            **details,
        })

    def _require_admin_actor(self, actor_id: Optional[str], action: str,
                             target: str) -> None:
        """Raise PermissionError unless actor_id is an existing ADMIN user."""
        actor = self.credentials.get(actor_id) if actor_id else None
        if actor is None or Role.ADMIN not in actor.roles:
            self._audit(action + "_denied", actor_id, target)
            raise PermissionError(
                f"{action} on '{target}' requires an actor with the ADMIN role "
                f"(got actor_id={actor_id!r})"
            )

    def _revoke_user_tokens(self, user_id: str) -> None:
        """Revoke every outstanding token of a user."""
        with self._mutation():  # one save for all tokens (AUD7-6-ENG r2)
            for token_id in [t for t, tok in self.tokens.items() if tok.user_id == user_id]:
                self.revoke_token(token_id)

    def _bump_token_epoch(self, user_id: str) -> None:
        """Invalidate every token and JWT issued to ``user_id`` so far (AUD7-2/F2)."""
        with self._mutation():
            self._token_epoch[user_id] = self._token_epoch.get(user_id, 0) + 1
            self._save_state_locked()

    def _current_epoch(self, user_id: Any) -> int:
        """The user's token epoch; capture it BEFORE the credential check (AUD7-6-F2)."""
        with self._lock:
            return self._token_epoch.get(user_id, 0) if isinstance(user_id, str) else 0

    def _epoch_valid_locked(self, user_id: str, epoch: int) -> bool:
        """Caller holds ``self._lock``: user exists, is active, epoch unchanged."""
        cred = self.credentials.get(user_id)
        return (cred is not None and self._user_active(cred)
                and self._token_epoch.get(user_id, 0) == epoch)

    @staticmethod
    def _user_active(cred: Credential) -> bool:
        """False for expired or deactivated (``metadata['active'] is False``) users."""
        if cred.expires_at and datetime.utcnow() > cred.expires_at:
            return False
        meta = cred.metadata or {}
        return meta.get("active", True) is not False and not meta.get("disabled", False)

    def _get_dummy_hash(self) -> str:
        """A stored-hash stand-in with the current work factor (AUD7-4).

        Verifying against it costs the same PBKDF2 as a real user, so
        unknown and locked users take the same time as a wrong password.
        """
        if self._dummy_hash is None:
            h, salt = self._hash_password(secrets.token_hex(16))
            self._dummy_hash = f"{salt}:{h}"
        return self._dummy_hash

    TOKEN_REAP_INTERVAL = 256
    # A revoked id is forgotten only this long after its token expired; the
    # JWT ``exp`` check rejects it on its own by then.
    REVOKED_GRACE_S = 300

    @staticmethod
    def _require_password(password: Any, what: str = "password") -> None:
        """AUD7-6: refuse non-str and empty passwords (ValueError)."""
        if not isinstance(password, str) or password == "":
            raise ValueError(f"{what} must be a non-empty string")

    def reap_expired_tokens(self) -> int:
        """Delete every expired opaque token. Returns the number removed (AUD7-6)."""
        with self._mutation():
            expired = [tid for tid, tok in self.tokens.items() if tok.is_expired()]
            for tid in expired:
                self.tokens.pop(tid, None)
                self._token_tv.pop(tid, None)
            changed = False
            cutoff = datetime.utcnow() - timedelta(seconds=self.REVOKED_GRACE_S)
            for tid in [t for t, e in self._revoked_expiry.items() if e < cutoff]:
                self._revoked_expiry.pop(tid, None)
                self.revoked_tokens.discard(tid)
                changed = True
            if changed:
                self._save_state_locked()
            self._issues_since_reap = 0
            return len(expired)

    def _maybe_reap_tokens(self) -> None:
        """Amortised reaping, called before every token insert."""
        with self._lock:
            self._issues_since_reap += 1
            if self._issues_since_reap >= self.TOKEN_REAP_INTERVAL:
                self.reap_expired_tokens()

    def _store_token(self, token_id: str, token: Token, epoch: int) -> bool:
        """Register a token under ``self._lock`` (AUD7-6-F1), reaping first.

        AUD7-6-F2: ``epoch`` is the user's token epoch captured before the
        credential check. If change_password/delete_user/a role change (or
        deactivation) happened since, the token is not stored and False is
        returned; callers then return None.
        """
        with self._lock:
            if not self._epoch_valid_locked(token.user_id, epoch):
                return False
            self._maybe_reap_tokens()
            self.tokens[token_id] = token
            self._token_tv[token_id] = epoch
            return True

    def _issue_token(self, user_id: str, auth_method_value: str,
                     extra_meta: Optional[Dict[str, Any]] = None,
                     epoch: Optional[int] = None) -> Optional[Token]:
        """Issue and register an opaque token for an authenticated user.

        Returns None when the user's epoch moved past ``epoch`` (AUD7-6-F2).
        """
        if epoch is None:
            epoch = self._current_epoch(user_id)
        cred = self.credentials.get(user_id)
        if cred is None:
            return None
        meta = {"auth_method": auth_method_value}
        if extra_meta:
            meta.update(extra_meta)
        token = Token(
            token_id=str(uuid.uuid4()),
            user_id=user_id,
            roles=list(cred.roles),
            tenant_id=cred.tenant_id,
            expires_at=datetime.utcnow() + timedelta(hours=self.token_ttl_hours),
            metadata=meta,
        )
        if not self._store_token(token.token_id, token, epoch):
            return None
        return token

    def mfa_enabled(self, user_id: str) -> bool:
        """True when the user has an enabled MFA configuration."""
        cfg = self._mfa_configs.get(user_id)
        return cfg is not None and cfg.enabled

    def create_user(
        self,
        user_id: str,
        password: str,
        roles: List[Role],
        tenant_id: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None
    ) -> Credential:
        """Create a new user with credentials."""
        # AUD7-6-F4: cheap pre-check, then hash outside the lock, then the
        # authoritative check-and-insert under self._lock.
        with self._lock:
            if user_id in self.credentials:
                raise ValueError(f"User {user_id} already exists")
        self._require_password(password)

        # Hash password
        pwd_hash, salt = self._hash_password(password)
        credential_hash = f"{salt}:{pwd_hash}"

        credential = Credential(
            user_id=user_id,
            auth_method=AuthMethod.BASIC,
            credential_hash=credential_hash,
            roles=list(roles),
            tenant_id=tenant_id,
            metadata=metadata or {}
        )

        with self._mutation():
            if user_id in self.credentials:
                raise ValueError(f"User {user_id} already exists")
            self.credentials[user_id] = credential
            self._invalidate_permission_cache(user_id)
            self._save_state_locked()

        return credential

    def authenticate(
        self,
        user_id: str,
        credential: str,
        auth_method: AuthMethod = AuthMethod.API_KEY,
        mfa_code: Optional[str] = None
    ) -> Optional[Token]:
        """Authenticate a user and return a token if successful.

        Args:
            mfa_code: Required when the user has MFA enabled (AUD7-5). Without
                a valid, unused code no token is issued (returns None); use
                ``begin_login`` / ``complete_mfa_login`` for a two-step flow.

        Failures count towards a per-user lockout (AUD7-4). Unknown, locked
        and inactive users run the same PBKDF2 as a wrong password and all
        return None, so neither timing nor the result is an oracle.
        """
        epoch = self._current_epoch(user_id)  # AUD7-6-F2: before the check
        if not self._check_password(user_id, credential, auth_method):
            return None
        if self.mfa_enabled(user_id):
            if mfa_code is None or not self.verify_mfa(user_id, mfa_code):
                return None
        return self._issue_token(user_id, auth_method.value, epoch=epoch)

    def _check_password(self, user_id: Any, credential: Any,
                        auth_method: AuthMethod) -> bool:
        """Constant-work password check with lockout. True only on success."""
        # Only password-style methods are accepted here. TOKEN/JWT/OAUTH/
        # LDAP/SAML have dedicated entry points (validate_token, validate_jwt,
        # authenticate_oauth/ldap/saml). The stored hash is never a credential.
        if auth_method not in (AuthMethod.BASIC, AuthMethod.API_KEY):
            return False
        # Namespaced tuple keys (AUTH-F1): a user named "mfa:bob" must not
        # share a limiter key with bob's MFA or LDAP counters.
        key = ("pw", user_id) if isinstance(user_id, str) else ("pw-nonstr", repr(user_id))
        user_cred = self.credentials.get(user_id) if isinstance(user_id, str) else None
        stored = user_cred.credential_hash if user_cred is not None else self._get_dummy_hash()
        locked = self._limiter.is_locked(key, None)
        ok = self._verify_password(credential, stored)  # always pay PBKDF2
        if locked:
            return False
        if not ok or user_cred is None or not self._user_active(user_cred):
            self._limiter.record_failure(key, None)
            return False
        self._limiter.record_success(key)
        self._rehash_if_needed(user_id, credential)
        return True

    def begin_login(self, user_id: str, credential: str,
                    auth_method: AuthMethod = AuthMethod.API_KEY) -> Optional[Dict[str, Any]]:
        """Two-step login (AUD7-5, additive API).

        Returns None on failure, ``{"status": "ok", "token": Token}`` for a
        user without MFA, or ``{"status": "mfa_required", "challenge": id}``
        when MFA is enabled; finish with ``complete_mfa_login``. A challenge
        is single use and expires after ``MFA_CHALLENGE_TTL_S``.
        """
        epoch = self._current_epoch(user_id)  # AUD7-6-F2: before the check
        if not self._check_password(user_id, credential, auth_method):
            return None
        if not self.mfa_enabled(user_id):
            tok = self._issue_token(user_id, auth_method.value, epoch=epoch)
            return None if tok is None else {"status": "ok", "token": tok}
        challenge = secrets.token_urlsafe(32)
        now = time.monotonic()
        with self._lock:
            for cid in [c for c, v in self._mfa_challenges.items() if v[2] <= now]:
                del self._mfa_challenges[cid]
            self._mfa_challenges[challenge] = (user_id, auth_method.value,
                                               now + MFA_CHALLENGE_TTL_S, epoch)
        return {"status": "mfa_required", "challenge": challenge}

    def complete_mfa_login(self, challenge: str, code: str) -> Optional[Token]:
        """Finish a ``begin_login`` MFA challenge. Returns a Token or None.

        The challenge is consumed by the first attempt, right or wrong.
        """
        with self._lock:
            entry = self._mfa_challenges.pop(challenge, None) if isinstance(challenge, str) else None
        if entry is None or entry[2] <= time.monotonic():
            return None
        user_id, method_value, _, epoch = entry
        cred = self.credentials.get(user_id)
        if cred is None or not self._user_active(cred):
            return None
        if not self.verify_mfa(user_id, code):
            return None
        return self._issue_token(user_id, method_value, epoch=epoch)

    def validate_token(self, token_id: str) -> Optional[Token]:
        """Validate a token and return token info if valid."""
        with self._lock:
            if token_id in self.revoked_tokens:
                return None
            token = self.tokens.get(token_id)
            if token is None:
                return None
            if token.is_expired():
                self.tokens.pop(token_id, None)
                self._token_tv.pop(token_id, None)
                return None
            # AUD7-6-F2: issued before a password change/delete/role change.
            if not self._epoch_valid_locked(token.user_id,
                                            self._token_tv.get(token_id, -1)):
                return None
            return token

    def revoke_token(self, token_id: str) -> bool:
        """Revoke a token."""
        with self._mutation():
            token = self.tokens.pop(token_id, None)
            self._token_tv.pop(token_id, None)
            if token is None:
                return False
            self.revoked_tokens.add(token_id)
            if token.expires_at is not None:
                self._revoked_expiry[token_id] = token.expires_at
            self._save_state_locked()
            return True

    def authorize(
        self,
        user_id: str,
        permission: Permission,
        tenant_id: Optional[str] = None
    ) -> bool:
        """Check if user has permission to perform an action."""
        if user_id not in self.credentials:
            return False

        user_cred = self.credentials[user_id]

        # Check tenant isolation
        if tenant_id and user_cred.tenant_id and tenant_id != user_cred.tenant_id:
            return False

        # Admin role has all permissions
        if Role.ADMIN in user_cred.roles:
            return True

        # Check role-based permissions
        if permission.action == "read":
            # Readonly, user, and service roles can read
            return any(role in user_cred.roles for role in [Role.READONLY, Role.USER, Role.SERVICE])

        elif permission.action in ("write", "update", "delete"):
            # Only user and service roles can write
            return any(role in user_cred.roles for role in [Role.USER, Role.SERVICE])

        elif permission.action == "admin":
            # Only admin role can perform admin actions
            return Role.ADMIN in user_cred.roles

        # Default deny
        return False

    def add_role(self, user_id: str, role: Role,
                 actor_id: Optional[str] = None) -> bool:
        """Add a role to a user.

        Args:
            user_id: Target user.
            role: Role to add.
            actor_id: User performing the change; must hold Role.ADMIN.

        Raises:
            PermissionError: If actor_id is missing or not an ADMIN.

        Token policy: tokens snapshot roles at issue time, and every token
        (opaque and JWT) issued before the change is invalidated (token epoch
        bump, AUD7-2 / AUD7-6-F2); the user must re-authenticate.
        """
        self._require_admin_actor(actor_id, "add_role", user_id)
        if user_id not in self.credentials:
            return False

        with self._mutation():
            if role in self.credentials[user_id].roles:
                return True
            self.credentials[user_id].roles.append(role)
            self._invalidate_permission_cache(user_id)
            self._bump_token_epoch(user_id)
            self._audit("add_role", actor_id, user_id, role=role.value)

        return True

    def remove_role(self, user_id: str, role: Role,
                    actor_id: Optional[str] = None) -> bool:
        """Remove a role from a user.

        Requires an ADMIN actor (PermissionError otherwise). Because tokens
        snapshot roles, the user's outstanding tokens are revoked so the
        removed role cannot outlive the change.
        """
        self._require_admin_actor(actor_id, "remove_role", user_id)
        if user_id not in self.credentials:
            return False

        with self._mutation():
            if role not in self.credentials[user_id].roles:
                return True
            self.credentials[user_id].roles.remove(role)
            self._invalidate_permission_cache(user_id)
            self._bump_token_epoch(user_id)
            self._revoke_user_tokens(user_id)
            self._audit("remove_role", actor_id, user_id, role=role.value)

        return True

    def get_user_roles(self, user_id: str) -> List[Role]:
        """Get all roles for a user."""
        if user_id not in self.credentials:
            return []

        return self.credentials[user_id].roles.copy()

    def delete_user(self, user_id: str, actor_id: Optional[str] = None) -> bool:
        """Delete a user and all their credentials.

        Raises:
            PermissionError: If actor_id is not an ADMIN, or actor_id == user_id.
        """
        self._require_admin_actor(actor_id, "delete_user", user_id)
        if actor_id == user_id:
            self._audit("delete_user_denied", actor_id, user_id, reason="self")
            raise PermissionError("An admin cannot delete their own account")
        if user_id not in self.credentials:
            return False
        self._audit("delete_user", actor_id, user_id)

        # Bump the epoch first (AUD7-6-F2: in-flight logins cannot store a
        # token after this), then revoke; JWTs die with the bump even if the
        # user is re-created.
        # AUD7-6-ENG r2: bump + pop + revoke are ONE save; a failed save
        # restores memory (== disk) and raises.
        with self._mutation():
            self._bump_token_epoch(user_id)
            self.credentials.pop(user_id, None)
            self._save_state_locked()
            self._revoke_user_tokens(user_id)
        self._invalidate_permission_cache(user_id)

        return True

    def change_password(self, user_id: str, old_password: str, new_password: str) -> bool:
        """Change user password."""
        if user_id not in self.credentials:
            return False
        self._require_password(new_password, "new_password")

        # Verify old password (counts towards the lockout, AUD7-4)
        if not self._check_password(user_id, old_password, AuthMethod.BASIC):
            return False

        # Hash new password
        pwd_hash, salt = self._hash_password(new_password)  # slow, no lock
        with self._mutation():  # one save: hash, epoch, revocations
            cred = self.credentials.get(user_id)
            if cred is None:
                return False
            cred.credential_hash = f"{salt}:{pwd_hash}"
            self._bump_token_epoch(user_id)
            self._revoke_user_tokens(user_id)

        return True

    def _invalidate_permission_cache(self, user_id: str):
        """Invalidate permission cache for a user."""
        if user_id in self.permission_cache:
            del self.permission_cache[user_id]

    # ──────────────────────────────────────────────
    # OAuth / OIDC support
    # ──────────────────────────────────────────────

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

        Raises:
            ValueError: If provider is already registered.
        """
        if provider_name in self._oauth_providers:
            raise ValueError(f"OAuth provider '{provider_name}' is already registered")

        config = OAuthProviderConfig(
            provider_name=provider_name,
            client_id=client_id,
            client_secret=client_secret,
            discovery_url=discovery_url
        )

        self._oauth_providers[provider_name] = config
        self._oauth_expected_tokens[provider_name] = {}
        return config

    def register_oauth_token(
        self,
        provider_name: str,
        authorization_code: str,
        user_id: str
    ) -> None:
        """Register an expected OAuth authorization code for testing/simulation.

        In a real system the provider would validate codes. This method allows
        pre-registering codes that ``authenticate_oauth`` will accept.

        Args:
            provider_name: Name of the registered OAuth provider.
            authorization_code: The authorization code to accept.
            user_id: The user_id to associate with this code.

        Raises:
            ValueError: If provider is not registered or user does not exist.
        """
        if provider_name not in self._oauth_providers:
            raise ValueError(f"OAuth provider '{provider_name}' is not registered")
        if user_id not in self.credentials:
            raise ValueError(f"User '{user_id}' does not exist")

        self._oauth_expected_tokens[provider_name][authorization_code] = user_id

    def authenticate_oauth(
        self,
        provider: str,
        authorization_code: str
    ) -> Optional[Token]:
        """Authenticate a user via an OAuth/OIDC provider.

        In this pure-Python implementation the authorization code is validated
        against pre-registered expected tokens. In production this would
        exchange the code with the provider's token endpoint.

        Args:
            provider: Name of the registered OAuth provider.
            authorization_code: Authorization code from the provider.

        Returns:
            Token if authentication succeeds, None otherwise.
        """
        if provider not in self._oauth_providers:
            return None

        expected = self._oauth_expected_tokens.get(provider, {})
        user_id = expected.get(authorization_code)
        if user_id is None:
            return None

        epoch = self._current_epoch(user_id)  # AUD7-6-F2
        user_cred = self.credentials.get(user_id)
        if user_cred is None:
            return None

        # Generate token
        token_id = str(uuid.uuid4())
        expires_at = datetime.utcnow() + timedelta(hours=self.token_ttl_hours)

        token = Token(
            token_id=token_id,
            user_id=user_id,
            roles=list(user_cred.roles),
            tenant_id=user_cred.tenant_id,
            expires_at=expires_at,
            metadata={
                "auth_method": AuthMethod.OAUTH.value,
                "oauth_provider": provider
            }
        )

        # Consume the authorization code (single use) even if refused below
        expected.pop(authorization_code, None)
        if not self._store_token(token_id, token, epoch):
            return None

        return token

    # ──────────────────────────────────────────────
    # Multi-factor authentication (MFA)
    # ──────────────────────────────────────────────

    def _generate_totp_secret(self) -> str:
        """Generate a random secret for TOTP.

        Returns:
            A hex-encoded 20-byte secret suitable for HMAC-SHA1.
        """
        return secrets.token_hex(20)

    def _compute_totp(self, secret_hex: str, time_step: Optional[int] = None) -> str:
        """Compute a TOTP code per RFC 6238 using HMAC-SHA1.

        Args:
            secret_hex: Hex-encoded shared secret.
            time_step: Override time step counter (for testing). If None, derived
                       from current UTC time.

        Returns:
            A zero-padded numeric string of ``_totp_digits`` length.
        """
        if time_step is None:
            time_step = int(time.time()) // self._totp_period

        secret_bytes = bytes.fromhex(secret_hex)
        msg = struct.pack(">Q", time_step)

        hmac_digest = hmac.new(secret_bytes, msg, hashlib.sha1).digest()

        # Dynamic truncation (RFC 4226 section 5.4)
        offset = hmac_digest[-1] & 0x0F
        code_int = (
            ((hmac_digest[offset] & 0x7F) << 24)
            | ((hmac_digest[offset + 1] & 0xFF) << 16)
            | ((hmac_digest[offset + 2] & 0xFF) << 8)
            | (hmac_digest[offset + 3] & 0xFF)
        )

        code = code_int % (10 ** self._totp_digits)
        return str(code).zfill(self._totp_digits)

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
            MFA configuration including the generated secret.

        Raises:
            ValueError: If user does not exist, MFA type is unsupported,
                        or MFA is already enabled.
        """
        if user_id not in self.credentials:
            raise ValueError(f"User '{user_id}' does not exist")

        if user_id in self._mfa_configs and self._mfa_configs[user_id].enabled:
            raise ValueError(f"MFA is already enabled for user '{user_id}'")

        try:
            mfa_enum = MFAType(mfa_type)
        except ValueError:
            raise ValueError(f"Unsupported MFA type: '{mfa_type}'")

        secret = self._generate_totp_secret()

        config = MFAConfig(
            user_id=user_id,
            mfa_type=mfa_enum,
            secret=secret,
            enabled=True
        )

        with self._mutation():
            self._mfa_configs[user_id] = config
            self._save_state_locked()
        return config

    def verify_mfa(self, user_id: str, code: str) -> bool:
        """Verify a multi-factor authentication code.

        Accepts the current TOTP code as well as the immediately preceding
        and following codes (window of +/- 1 time step) to account for
        clock skew.

        Args:
            user_id: The user to verify MFA for.
            code: The MFA code to verify.

        Returns:
            True if the code is valid, False otherwise (never raises).
            If persisting the accepted step fails, the result is False
            (fail closed) and the event is logged.

        Hardening (AUD7-4/5): codes are compared as ASCII bytes (None, non-str
        and non-ASCII input is False); a time step at or before the last
        accepted one is refused (no replay); failures count towards a
        per-user lockout under the ``("mfa", user)`` key, and a locked user gets False.
        """
        if not isinstance(user_id, str):
            return False
        key = ("mfa", user_id)
        if self._limiter.is_locked(key, None):
            return False
        try:
            code_b = code.encode("ascii") if isinstance(code, str) else None
        except UnicodeEncodeError:
            code_b = None
        mfa_config = self._mfa_configs.get(user_id)
        if code_b is None or mfa_config is None or not mfa_config.enabled:
            self._limiter.record_failure(key, None)
            return False

        current_step = int(time.time()) // self._totp_period
        matched = None
        try:
            with self._mutation():  # saves only when a step was accepted
                last = self._mfa_last_step.get(user_id, -1)
                # Allow a window of +/- 1 time step for clock skew
                for offset in (-1, 0, 1):
                    step = current_step + offset
                    expected = self._compute_totp(mfa_config.secret, step).encode("ascii")
                    if hmac.compare_digest(code_b, expected) and step > last:
                        matched = step
                if matched is not None:
                    self._mfa_last_step[user_id] = matched
                    self._save_state_locked()
        except Exception as exc:  # noqa: BLE001
            # AUD7-6-ENG r3: fail closed. The accepted step could not be made
            # durable (replay protection would not survive a restart), so the
            # login is denied; never raise.
            _logger.warning("verify_mfa: auth state save failed for a user; "
                            "MFA denied (%s)", type(exc).__name__)
            return False
        if matched is None:
            self._limiter.record_failure(key, None)
            return False
        self._limiter.record_success(key)
        return True

    def disable_mfa(self, user_id: str) -> bool:
        """Disable multi-factor authentication for a user.

        Args:
            user_id: The user to disable MFA for.

        Returns:
            True if MFA was disabled, False if user not found or MFA not enabled.
        """
        if user_id not in self._mfa_configs:
            return False

        if not self._mfa_configs[user_id].enabled:
            return False

        with self._mutation():
            self._mfa_configs[user_id].enabled = False
            self._save_state_locked()
        return True

    # ──────────────────────────────────────────────
    # JWT token generation and validation
    # ──────────────────────────────────────────────

    @staticmethod
    def _base64url_encode(data: bytes) -> str:
        """Base64url encode without padding (per RFC 7515)."""
        import base64
        return base64.urlsafe_b64encode(data).rstrip(b'=').decode('ascii')

    @staticmethod
    def _base64url_decode(s: str) -> bytes:
        """Base64url decode with padding restoration."""
        import base64
        padding = 4 - len(s) % 4
        if padding != 4:
            s += '=' * padding
        return base64.urlsafe_b64decode(s.encode('ascii'))

    def generate_jwt(self, user_id: str, extra_claims: Optional[Dict[str, Any]] = None) -> str:
        """Generate a signed JWT (JSON Web Token) using HMAC-SHA256.

        The token follows the compact serialization format:
        header.payload.signature

        Args:
            user_id: User to generate token for.
            extra_claims: Additional claims to include in the payload.

        Returns:
            Compact JWT string.

        Raises:
            ValueError: If user does not exist.
        """
        epoch = self._current_epoch(user_id)  # AUD7-6-F2
        user_cred = self.credentials.get(user_id)
        if user_cred is None:
            raise ValueError(f"User '{user_id}' does not exist")
        now = int(time.time())
        exp = now + (self.token_ttl_hours * 3600)

        # Header
        import json as _json
        header = {"alg": "HS256", "typ": "JWT"}
        header_b64 = self._base64url_encode(_json.dumps(header, separators=(',', ':')).encode())

        # Payload
        payload = {
            "sub": user_id,
            "roles": [r.value for r in user_cred.roles],
            "iat": now,
            "exp": exp,
            "jti": str(uuid.uuid4()),
        }
        if user_cred.tenant_id:
            payload["tenant_id"] = user_cred.tenant_id
        if extra_claims:
            # Reserved claims are refused outright (AUTH-F1): a caller-chosen
            # jti would overwrite another user's entry in self.tokens.
            if not isinstance(extra_claims, dict) or any(
                    k in _RESERVED_JWT_CLAIMS for k in extra_claims):
                raise ValueError("extra_claims may not set reserved claims")
            payload.update(extra_claims)
        payload["tv"] = epoch

        payload_b64 = self._base64url_encode(_json.dumps(payload, separators=(',', ':')).encode())

        # Signature (HMAC-SHA256)
        signing_input = f"{header_b64}.{payload_b64}"
        signature = hmac.new(
            self._jwt_secret.encode('utf-8'),
            signing_input.encode('ascii'),
            hashlib.sha256
        ).digest()
        signature_b64 = self._base64url_encode(signature)

        jwt_token = f"{header_b64}.{payload_b64}.{signature_b64}"

        # Also register as an internal token for validate_token compatibility
        token = Token(
            token_id=payload["jti"],
            user_id=user_id,
            roles=list(user_cred.roles),
            tenant_id=user_cred.tenant_id,
            expires_at=datetime.utcnow() + timedelta(hours=self.token_ttl_hours),
            metadata={"auth_method": "jwt", "jwt": jwt_token}
        )
        if not self._store_token(payload["jti"], token, epoch):
            raise ValueError(f"User '{user_id}' changed during token issue")

        return jwt_token

    def validate_jwt(self, jwt_token: str) -> Optional[Dict[str, Any]]:
        """Validate a JWT against its signature, expiry and current user state.

        Returns None (never raises) for any malformed input (AUD7-3): wrong
        type, bad base64 or JSON, a header other than HS256, missing or
        non-numeric ``exp``, missing ``sub`` or ``jti``. The token is also
        rejected (AUD7-2) when its ``jti`` was revoked, the user no longer
        exists or is inactive, or the user's token epoch moved on since issue
        (``delete_user``, ``change_password``, ``add_role``/``remove_role``).
        On success the returned payload carries the user's *current* roles
        and tenant.
        """
        try:
            return self._validate_jwt(jwt_token)
        except Exception:
            return None

    def _validate_jwt(self, jwt_token: Any) -> Optional[Dict[str, Any]]:
        if not isinstance(jwt_token, str) or len(jwt_token) > _MAX_JWT_LEN:
            return None
        parts = jwt_token.split('.')
        if len(parts) != 3 or not all(parts):
            return None
        header_b64, payload_b64, signature_b64 = parts

        signing_input = f"{header_b64}.{payload_b64}"
        expected_sig = hmac.new(
            self._jwt_secret.encode('utf-8'),
            signing_input.encode('ascii'),
            hashlib.sha256
        ).digest()
        actual_sig = self._base64url_decode(signature_b64)
        if not hmac.compare_digest(expected_sig, actual_sig):
            return None

        header = json.loads(self._base64url_decode(header_b64))
        if not isinstance(header, dict) or header.get("alg") != "HS256":
            return None
        payload = json.loads(self._base64url_decode(payload_b64))
        if not isinstance(payload, dict):
            return None

        exp = payload.get('exp')
        if isinstance(exp, bool) or not isinstance(exp, (int, float)) \
                or not math.isfinite(exp):
            return None
        if time.time() > exp:
            return None
        sub, jti = payload.get('sub'), payload.get('jti')
        if not isinstance(sub, str) or not sub or not isinstance(jti, str) or not jti:
            return None
        tv = payload.get('tv')
        if isinstance(tv, bool) or not isinstance(tv, int):
            return None
        with self._lock:
            if jti in self.revoked_tokens:
                return None
            if not self._epoch_valid_locked(sub, tv):
                return None
            cred = self.credentials.get(sub)

        payload["roles"] = [r.value for r in cred.roles]
        if cred.tenant_id:
            payload["tenant_id"] = cred.tenant_id
        else:
            payload.pop("tenant_id", None)
        return payload

    # ──────────────────────────────────────────────
    # Token refresh
    # ──────────────────────────────────────────────

    def refresh_token(self, token_id: str) -> Optional[Token]:
        """Refresh an existing token, issuing a new one and revoking the old.

        Args:
            token_id: The token to refresh.

        Returns:
            A new Token if the original is valid, None otherwise.
        """
        # AUD7-6-F2: validate and consume the old token atomically (no double
        # spend) and carry its issue epoch, so a refresh cannot outlive a
        # password change / delete / role change.
        with self._mutation():
            original = self.validate_token(token_id)
            if original is None:
                return None
            epoch = self._token_tv.get(token_id, -1)
            self.revoke_token(token_id)

        # Issue a new token
        new_token_id = str(uuid.uuid4())
        expires_at = datetime.utcnow() + timedelta(hours=self.token_ttl_hours)

        new_token = Token(
            token_id=new_token_id,
            user_id=original.user_id,
            roles=list(original.roles),
            tenant_id=original.tenant_id,
            expires_at=expires_at,
            metadata=dict(original.metadata) if original.metadata else {}
        )

        if not self._store_token(new_token_id, new_token, epoch):
            return None
        return new_token

    # ──────────────────────────────────────────────
    # LDAP integration
    # ──────────────────────────────────────────────

    def register_ldap_server(
        self,
        server_url: str,
        base_dn: str,
        bind_dn: str
    ) -> LDAPServerConfig:
        """Register an LDAP server configuration.

        Args:
            server_url: LDAP server URL (e.g., 'ldap://ldap.example.com:389').
            base_dn: Base distinguished name for searches.
            bind_dn: Bind distinguished name for authentication.

        Returns:
            The registered LDAP server configuration.

        Raises:
            ValueError: If an LDAP server is already registered.
        """
        if self._ldap_server is not None:
            raise ValueError("An LDAP server is already registered")
        # AUD7-8: there is no real directory bind; say so loudly.
        warnings.warn(
            "AuthService LDAP support is a NON-PRODUCTION simulation: no "
            "directory is contacted and pre-registered LDAP passwords are "
            "held in plaintext in memory", UserWarning, stacklevel=2)

        config = LDAPServerConfig(
            server_url=server_url,
            base_dn=base_dn,
            bind_dn=bind_dn
        )

        self._ldap_server = config
        return config

    def register_ldap_user(
        self,
        username: str,
        password: str,
        groups: Optional[List[str]] = None
    ) -> LDAPUser:
        """Pre-register an LDAP user for testing/simulation.

        In a real system, users would be looked up against the LDAP directory.
        This method allows pre-registering users that ``authenticate_ldap``
        will accept.

        Args:
            username: LDAP username.
            password: LDAP password.
            groups: List of LDAP groups the user belongs to.

        Returns:
            The registered LDAP user.

        Raises:
            ValueError: If no LDAP server is registered or the user is
                        already registered.
        """
        if self._ldap_server is None:
            raise ValueError("No LDAP server is registered")

        if username in self._ldap_users:
            raise ValueError(f"LDAP user '{username}' is already registered")
        self._require_password(password)

        ldap_user = LDAPUser(
            username=username,
            password=password,
            groups=groups or []
        )

        self._ldap_users[username] = ldap_user
        return ldap_user

    def authenticate_ldap(
        self,
        username: str,
        password: str,
        mfa_code: Optional[str] = None
    ) -> Optional[Token]:
        """Authenticate a user via LDAP.

        Hardening (AUD7-4/5): failures count towards a per-user lockout under
        the ``("ldap", user)`` key (a locked user gets None like a wrong password);
        when the local account has MFA enabled, ``mfa_code`` is required.

        Simulates LDAP bind authentication by verifying the username and
        password against pre-registered LDAP users. If the LDAP user has
        a matching local account, a token is issued for that account.
        If no local account exists, a new user is auto-provisioned with
        the USER role.

        Args:
            username: LDAP username.
            password: LDAP password.

        Returns:
            Token if authentication succeeds, None otherwise.
        """
        if self._ldap_server is None or not isinstance(username, str):
            return None
        key = ("ldap", username)
        epoch = self._current_epoch(username)  # AUD7-6-F2: before the check
        locked = self._limiter.is_locked(key, None)

        # Look up pre-registered LDAP user; compare even for unknown users
        ldap_user = self._ldap_users.get(username)
        stored = ldap_user.password if ldap_user is not None else secrets.token_hex(16)
        try:
            ok = hmac.compare_digest(stored.encode('utf-8'), password.encode('utf-8'))
        except Exception:
            ok = False
        if locked:
            return None
        if not ok or ldap_user is None:
            self._limiter.record_failure(key, None)
            return None
        existing = self.credentials.get(username)
        if existing is not None and not self._user_active(existing):
            self._limiter.record_failure(key, None)
            return None
        self._limiter.record_success(key)
        if self.mfa_enabled(username):
            if mfa_code is None or not self.verify_mfa(username, mfa_code):
                return None

        # Auto-provision local user if not already present
        if username not in self.credentials:
            # Map LDAP groups to roles
            roles = self._map_ldap_groups_to_roles(ldap_user.groups)
            pwd_hash, salt = self._hash_password(password)
            credential_hash = f"{salt}:{pwd_hash}"

            credential = Credential(
                user_id=username,
                auth_method=AuthMethod.LDAP,
                credential_hash=credential_hash,
                roles=roles,
                metadata={"ldap_groups": ldap_user.groups}
            )
            # AUD7-6-F3: never re-provision a user deleted (epoch bumped)
            # after this login started.
            with self._mutation():
                if self._token_epoch.get(username, 0) != epoch:
                    return None
                if username not in self.credentials:
                    self.credentials[username] = credential
                    self._save_state_locked()

        user_cred = self.credentials.get(username)
        if user_cred is None:
            return None

        # Generate token
        token_id = str(uuid.uuid4())
        expires_at = datetime.utcnow() + timedelta(hours=self.token_ttl_hours)

        token = Token(
            token_id=token_id,
            user_id=username,
            roles=list(user_cred.roles),
            tenant_id=user_cred.tenant_id,
            expires_at=expires_at,
            metadata={
                "auth_method": AuthMethod.LDAP.value,
                "ldap_server": self._ldap_server.server_url,
                "ldap_groups": ldap_user.groups
            }
        )

        if not self._store_token(token_id, token, epoch):
            return None
        return token

    def _map_ldap_groups_to_roles(self, groups: List[str]) -> List[Role]:
        """Map LDAP group names to internal roles.

        Args:
            groups: List of LDAP group names.

        Returns:
            List of mapped roles. Defaults to [Role.USER] if no mapping found.
        """
        roles = []

        # Built-in mapping deliberately excludes ADMIN: a directory group name
        # must never confer ADMIN unless explicitly configured in
        # ``self.ldap_group_role_map`` (an operator allowlist).
        group_role_map = {
            "users": Role.USER,
            "readonly": Role.READONLY,
            "read-only": Role.READONLY,
            "services": Role.SERVICE,
            "service": Role.SERVICE,
        }

        explicit = {g.lower(): r for g, r in self.ldap_group_role_map.items()}
        for group in groups:
            group_lower = group.lower()
            role = explicit.get(group_lower, group_role_map.get(group_lower))
            if role is not None:
                if role not in roles:
                    roles.append(role)

        if not roles:
            roles.append(Role.USER)

        return roles

    # ──────────────────────────────────────────────
    # SAML integration
    # ──────────────────────────────────────────────

    def register_saml_provider(
        self,
        provider_name: str,
        metadata_url: str,
        entity_id: str
    ) -> SAMLProviderConfig:
        """Register a SAML Identity Provider.

        Args:
            provider_name: Unique name for the SAML provider.
            metadata_url: URL to the IdP metadata.
            entity_id: SAML entity ID.

        Returns:
            The registered SAML provider configuration.

        Raises:
            ValueError: If provider is already registered.
        """
        if provider_name in self._saml_providers:
            raise ValueError(f"SAML provider '{provider_name}' is already registered")
        # AUD7-8: assertions are not parsed or signature-checked.
        warnings.warn(
            "AuthService SAML support is a NON-PRODUCTION simulation: "
            "assertions are not parsed or signature-verified; any "
            "pre-registered response id is accepted", UserWarning, stacklevel=2)

        config = SAMLProviderConfig(
            provider_name=provider_name,
            metadata_url=metadata_url,
            entity_id=entity_id
        )

        self._saml_providers[provider_name] = config
        self._saml_expected_responses[provider_name] = {}
        return config

    def register_saml_response(
        self,
        provider_name: str,
        response_id: str,
        user_id: str
    ) -> SAMLResponse:
        """Pre-register an expected SAML response for testing/simulation.

        In a real system the IdP would sign SAML assertions. This method
        allows pre-registering response IDs that ``authenticate_saml``
        will accept.

        Args:
            provider_name: Name of the registered SAML provider.
            response_id: The SAML response ID to accept.
            user_id: The user_id to associate with this response.

        Returns:
            The registered SAML response.

        Raises:
            ValueError: If provider is not registered or user does not exist.
        """
        if provider_name not in self._saml_providers:
            raise ValueError(f"SAML provider '{provider_name}' is not registered")
        if user_id not in self.credentials:
            raise ValueError(f"User '{user_id}' does not exist")

        saml_response = SAMLResponse(
            provider_name=provider_name,
            response_id=response_id,
            user_id=user_id
        )

        self._saml_expected_responses[provider_name][response_id] = user_id
        return saml_response

    def authenticate_saml(
        self,
        provider_name: str,
        saml_response: str
    ) -> Optional[Token]:
        """Authenticate a user via SAML.

        In this pure-Python implementation the SAML response is validated
        against pre-registered expected responses. In production this would
        validate the SAML assertion signature and extract attributes.

        Args:
            provider_name: Name of the registered SAML provider.
            saml_response: SAML response ID from the IdP.

        Returns:
            Token if authentication succeeds, None otherwise.
        """
        if provider_name not in self._saml_providers:
            return None

        expected = self._saml_expected_responses.get(provider_name, {})
        user_id = expected.get(saml_response)
        if user_id is None:
            return None

        epoch = self._current_epoch(user_id)  # AUD7-6-F2
        user_cred = self.credentials.get(user_id)
        if user_cred is None:
            return None

        # Generate token
        token_id = str(uuid.uuid4())
        expires_at = datetime.utcnow() + timedelta(hours=self.token_ttl_hours)

        token = Token(
            token_id=token_id,
            user_id=user_id,
            roles=list(user_cred.roles),
            tenant_id=user_cred.tenant_id,
            expires_at=expires_at,
            metadata={
                "auth_method": AuthMethod.SAML.value,
                "saml_provider": provider_name
            }
        )

        # Consume the SAML response (single use) even if refused below
        expected.pop(saml_response, None)
        if not self._store_token(token_id, token, epoch):
            return None

        return token

    # ──────────────────────────────────────────────
    # Statistics
    # ──────────────────────────────────────────────

    def get_stats(self) -> Dict[str, Any]:
        """Get service statistics."""
        return {
            "total_users": len(self.credentials),
            "active_tokens": len(self.tokens),  # len() is atomic
            "revoked_tokens": len(self.revoked_tokens),
            "oauth_providers": len(self._oauth_providers),
            "mfa_enabled_users": sum(
                1 for c in self._mfa_configs.values() if c.enabled
            ),
            "ldap_configured": self._ldap_server is not None,
            "ldap_users": len(self._ldap_users),
            "saml_providers": len(self._saml_providers),
            "users_by_role": self._count_users_by_role()
        }

    def _count_users_by_role(self) -> Dict[str, int]:
        """Count users by role."""
        role_counts = {role.value: 0 for role in Role}

        for cred in self.credentials.values():
            for role in cred.roles:
                role_counts[role.value] += 1

        return role_counts


def main():
    """Example usage of Auth Service."""
    service = AuthService(token_ttl_hours=24)

    # AUD7-7: no fixed demo passwords and no demo admin account. The demo
    # password is random per run and is never printed.
    demo_password = secrets.token_urlsafe(16)
    user = service.create_user(
        user_id="john",
        password=demo_password,
        roles=[Role.USER],
        tenant_id="tenant1"
    )
    print(f"Created user: {user.user_id}")

    # Authenticate
    token = service.authenticate("john", demo_password)
    print("Authenticated")

    # Validate token
    valid_token = service.validate_token(token.token_id)
    print(f"Token valid: {valid_token is not None}")

    # Refresh token
    new_token = service.refresh_token(token.token_id)
    print(f"Refreshed token: {new_token is not None}")

    # Authorize
    perm = Permission(resource="table:users", action="read")
    can_read = service.authorize("john", perm, tenant_id="tenant1")
    print(f"Can read: {can_read}")

    # OAuth/OIDC
    provider = service.register_oauth_provider(
        provider_name="github",
        client_id="gh-client-id",
        client_secret=secrets.token_urlsafe(32),  # demo only, never a real secret
        discovery_url="https://github.com/.well-known/openid-configuration"
    )
    print(f"Registered OAuth provider: {provider.provider_name}")

    service.register_oauth_token("github", "code-abc123", "john")
    oauth_token = service.authenticate_oauth("github", "code-abc123")
    print(f"OAuth authenticated: {oauth_token is not None}")

    # Multi-factor authentication
    mfa_config = service.enable_mfa("john", mfa_type="totp")
    print(f"MFA enabled, secret length: {len(mfa_config.secret)}")

    totp_code = service._compute_totp(mfa_config.secret)
    verified = service.verify_mfa("john", totp_code)
    print(f"MFA verified: {verified}")

    disabled = service.disable_mfa("john")
    print(f"MFA disabled: {disabled}")

    # Get stats
    stats = service.get_stats()
    print(f"Stats: {stats}")


if __name__ == "__main__":
    main()
