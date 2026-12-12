"""Registry Service Implementation."""

import copy
import functools
import hashlib
import hmac
import ipaddress
import json
import re
import secrets
import socket
import random
import threading
import time
import urllib.parse
import urllib.request
import urllib.error
from datetime import datetime, timedelta
from typing import Any, Callable, Dict, List, Optional

from .interfaces import (
    IRegistryService,
    ServiceRegistration,
    ServiceStatus,
    CircuitBreakerState,
    CircuitBreakerConfig,
    LoadBalancingStrategy,
    LoadBalancerConfig,
    DistributedRegistryConfig
)


MAX_SERVICES_DEFAULT = 10_000
MAX_REMOTE_RESPONSE_BYTES = 1_048_576
_ID_RE = re.compile(r'^[A-Za-z0-9][A-Za-z0-9._:-]{0,255}$')
_MAX_FIELD_LEN = 1024


def _check_str(value: Any, message: str, max_len: int = _MAX_FIELD_LEN,
               allow_empty: bool = False) -> str:
    """Return value if it is a bounded str, else raise ValueError(message)."""
    if not isinstance(value, str) or len(value) > max_len:
        raise ValueError(message)
    if not allow_empty and not value:
        raise ValueError(message)
    if any(ord(c) < 32 for c in value):
        raise ValueError(message)
    return value


def _check_service_id(value: Any) -> str:
    """Validate a service_id (fixed-text ValueError)."""
    if not isinstance(value, str) or not _ID_RE.match(value):
        raise ValueError("invalid service_id")
    return value


def _hash_token(token: str) -> str:
    return hashlib.sha256(token.encode('utf-8')).hexdigest()


def _copy_registration(svc: ServiceRegistration) -> ServiceRegistration:
    """Detached copy of a registration (metadata deep-copied)."""
    out = copy.copy(svc)
    out.metadata = copy.deepcopy(svc.metadata)
    return out


def _validate_endpoint_url(url: Any) -> str:
    """Accept only http(s) URLs with a host; fixed-text ValueError."""
    if not isinstance(url, str) or len(url) > 2048:
        raise ValueError("invalid registry endpoint")
    try:
        parsed = urllib.parse.urlsplit(url)
        _ = parsed.port
    except ValueError:
        raise ValueError("invalid registry endpoint") from None
    if parsed.scheme not in ('http', 'https') or not parsed.hostname:
        raise ValueError("invalid registry endpoint")
    if parsed.username or parsed.password:
        raise ValueError("invalid registry endpoint")
    if any(ord(c) < 33 for c in url):
        raise ValueError("invalid registry endpoint")
    return url


def _is_public_ip(ip: str) -> bool:
    addr = ipaddress.ip_address(ip.split('%', 1)[0])
    if isinstance(addr, ipaddress.IPv6Address):
        # unwrap embedded IPv4 (mapped, 6to4, Teredo, NAT64 64:ff9b::/96)
        inner = addr.ipv4_mapped or addr.sixtofour or \
            (addr.teredo[1] if addr.teredo else None)
        if inner is None and addr in ipaddress.ip_network('64:ff9b::/96'):
            inner = ipaddress.IPv4Address(int(addr) & 0xFFFFFFFF)
        if inner is not None:
            if not _is_public_ip(str(inner)):
                return False
    # allowlist: only globally routable addresses (excludes CGNAT etc.)
    return addr.is_global and not addr.is_multicast


def _endpoint_target_allowed(url: str) -> bool:
    """True if every address the host resolves to is public."""
    host = urllib.parse.urlsplit(url).hostname
    try:
        infos = socket.getaddrinfo(host, None)
    except (OSError, UnicodeError):
        return False
    if not infos:
        return False
    try:
        return all(_is_public_ip(info[4][0]) for info in infos)
    except ValueError:
        return False


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """Refuse redirects (a redirect could point at an internal target)."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):  # noqa: D401
        raise urllib.error.HTTPError(req.full_url, code,
                                     "redirect refused", headers, fp)


_OPENER = urllib.request.build_opener(_NoRedirect)


def _read_capped(resp: Any) -> bytes:
    data = resp.read(MAX_REMOTE_RESPONSE_BYTES + 1)
    if len(data) > MAX_REMOTE_RESPONSE_BYTES:
        raise ValueError("remote response too large")
    return data


def _validate_remote_entry(remote_id: Any, rdata: Any) -> Optional[Dict[str, str]]:
    """Field-by-field validation of one pulled entry; None if invalid."""
    try:
        _check_service_id(remote_id)
        if not isinstance(rdata, dict):
            return None
        return {
            'service_name': _check_str(rdata.get('service_name', remote_id), "x", 256),
            'service_type': _check_str(rdata.get('service_type', 'unknown'), "x", 256),
            'endpoint': _check_str(rdata.get('endpoint', ''), "x", 2048, allow_empty=True),
            'version': _check_str(rdata.get('version', '0.0.0'), "x", 64),
        }
    except ValueError:
        return None


def _locked(method: Callable) -> Callable:
    """Run a method while holding the instance RLock."""
    @functools.wraps(method)
    def wrapper(self, *args, **kwargs):
        with self._lock:
            return method(self, *args, **kwargs)
    return wrapper


class RegistryService(IRegistryService):
    """Service discovery and registration.

    Thread-safe (one RLock). In-memory only: registrations are liveness
    state that services re-establish via register/heartbeat after restart.

    Heartbeat expiry is lazy: on get_service / list_services / get_instance /
    get_stats, any AVAILABLE or DEGRADED service whose last register or
    heartbeat is older than ``heartbeat_timeout_seconds`` (monotonic clock)
    is marked UNAVAILABLE. A later heartbeat makes it AVAILABLE again.
    ``heartbeat_timeout_seconds=None`` disables expiry.
    """

    def __init__(self, heartbeat_timeout_seconds: Optional[float] = 30,
                 clock: Callable[[], float] = time.monotonic,
                 max_services: int = MAX_SERVICES_DEFAULT,
                 allow_private_endpoints: bool = False) -> None:
        if (not isinstance(max_services, int) or isinstance(max_services, bool)
                or max_services < 1):
            raise ValueError("invalid max_services")
        self.services: Dict[str, ServiceRegistration] = {}
        self._max_services = max_services
        self._allow_private_endpoints = bool(allow_private_endpoints)
        # service_id -> sha256(owner token); returned once by register_service
        self._owner_hashes: Dict[str, str] = {}
        self.heartbeat_timeout = heartbeat_timeout_seconds
        self._lock = threading.RLock()
        self._clock = clock
        self._last_seen: Dict[str, float] = {}  # service_id -> monotonic time

        # Distributed registry
        self._distributed_config: Optional[DistributedRegistryConfig] = None

        # Circuit breakers: service_name -> CircuitBreakerConfig
        self._circuit_breakers: Dict[str, CircuitBreakerConfig] = {}

        # Load balancers: service_name -> LoadBalancerConfig
        self._load_balancers: Dict[str, LoadBalancerConfig] = {}

        # Instance registry for load balancing: service_name -> [service_ids]
        self._service_instances: Dict[str, List[str]] = {}

    def _expire_stale(self) -> None:
        """Mark services whose heartbeat has lapsed as UNAVAILABLE."""
        if self.heartbeat_timeout is None:
            return
        now = self._clock()
        for sid, svc in self.services.items():
            seen = self._last_seen.get(sid)
            if seen is None:
                self._last_seen[sid] = now  # e.g. pulled by remote sync
                continue
            if (svc.status != ServiceStatus.UNAVAILABLE
                    and now - seen > self.heartbeat_timeout):
                svc.status = ServiceStatus.UNAVAILABLE

    def _owner_ok(self, service_id: str, owner_token: Optional[str]) -> bool:
        expected = self._owner_hashes.get(service_id)
        if expected is None or not isinstance(owner_token, str):
            return False
        return hmac.compare_digest(expected, _hash_token(owner_token))

    @_locked
    def register_service(self, service: ServiceRegistration,
                         owner_token: Optional[str] = None) -> str:
        """Register (or re-register) a service; counts as a heartbeat.

        First registration of a ``service_id`` returns a fresh owner token
        (a truthy str). Re-registering an existing ``service_id`` requires
        that token (``owner_token=``) and returns it again; otherwise
        ValueError is raised and the existing entry is untouched, so a
        caller cannot hijack another service's endpoint.

        The registry stores a copy: status is reset to AVAILABLE and
        last_heartbeat to now, so a service that expired and re-registers
        (even with the same, already-mutated object) is live again, and
        later expiry never mutates the caller's object.

        Raises:
            ValueError: invalid fields, wrong/missing owner token, or the
                registry is at its ``max_services`` cap.
        """
        if not isinstance(service, ServiceRegistration):
            raise ValueError("invalid service registration")
        sid = _check_service_id(service.service_id)
        _check_str(service.service_name, "invalid service_name", 256)
        _check_str(service.service_type, "invalid service_type", 256)
        _check_str(service.endpoint, "invalid endpoint", 2048)
        _check_str(service.version, "invalid version", 64)
        if service.metadata is not None and not isinstance(service.metadata, dict):
            raise ValueError("invalid metadata")
        if sid in self.services:
            if not self._owner_ok(sid, owner_token):
                raise ValueError("service_id already registered by another owner")
            token = owner_token
        else:
            if len(self.services) >= self._max_services:
                raise ValueError("service registry is full")
            token = secrets.token_urlsafe(32)
        stored = copy.copy(service)
        stored.metadata = copy.deepcopy(service.metadata or {})
        stored.status = ServiceStatus.AVAILABLE
        stored.last_heartbeat = datetime.utcnow()
        self.services[sid] = stored
        self._owner_hashes[sid] = _hash_token(token)
        self._last_seen[sid] = self._clock()
        return token

    @_locked
    def deregister_service(self, service_id: str,
                           owner_token: Optional[str] = None) -> bool:
        """Deregister a service; requires its owner token.

        Returns False if the service is not registered.

        Raises:
            ValueError: the owner token is missing or wrong.
        """
        if service_id not in self.services:
            return False
        if not self._owner_ok(service_id, owner_token):
            raise ValueError("owner token does not match")
        del self.services[service_id]
        self._owner_hashes.pop(service_id, None)
        self._last_seen.pop(service_id, None)
        return True

    @_locked
    def get_service(self, service_id: str) -> Optional[ServiceRegistration]:
        """Get a copy of a service by ID (applies heartbeat expiry first)."""
        self._expire_stale()
        svc = self.services.get(service_id)
        return _copy_registration(svc) if svc is not None else None

    @_locked
    def list_services(self, service_type: Optional[str] = None) -> List[ServiceRegistration]:
        """List copies of all services, optionally filtered by type."""
        self._expire_stale()
        services = list(self.services.values())
        if service_type:
            services = [s for s in services if s.service_type == service_type]
        return [_copy_registration(s) for s in services]

    @_locked
    def heartbeat(self, service_id: str) -> bool:
        """Update service heartbeat and mark it AVAILABLE."""
        if service_id in self.services:
            self._last_seen[service_id] = self._clock()
            self.services[service_id].last_heartbeat = datetime.utcnow()
            self.services[service_id].status = ServiceStatus.AVAILABLE
            return True
        return False

    @_locked
    def update_status(self, service_id: str, status: ServiceStatus) -> bool:
        """Update service status."""
        if not isinstance(status, ServiceStatus):
            raise ValueError("invalid status")
        if service_id in self.services:
            self.services[service_id].status = status
            return True
        return False

    # ──────────────────────────────────────────────
    # Distributed registry (etcd/Consul simulation)
    # ──────────────────────────────────────────────

    @_locked
    def enable_distributed_mode(
        self,
        backend: str = 'etcd',
        endpoints: Optional[List[str]] = None
    ) -> DistributedRegistryConfig:
        """Enable distributed registry mode.

        Simulates connecting to an external service registry backend
        such as etcd or Consul for distributed service discovery.

        Args:
            backend: Backend type ('etcd' or 'consul'). Default: 'etcd'.
            endpoints: List of backend endpoints. Defaults to localhost.

        Returns:
            The distributed registry configuration.

        Raises:
            ValueError: If backend is not supported or already enabled.
        """
        valid_backends = {'etcd', 'consul'}
        if backend not in valid_backends:
            raise ValueError("unsupported backend (supported: consul, etcd)")

        if self._distributed_config is not None and self._distributed_config.enabled:
            raise ValueError("distributed mode is already enabled")

        if endpoints is None:
            if backend == 'etcd':
                endpoints = ['http://localhost:2379']
            else:
                endpoints = ['http://localhost:8500']
        if not isinstance(endpoints, list) or not 1 <= len(endpoints) <= 16:
            raise ValueError("invalid registry endpoint")
        endpoints = [_validate_endpoint_url(e) for e in endpoints]

        config = DistributedRegistryConfig(
            backend=backend,
            endpoints=endpoints,
            enabled=True,
            last_sync=None,
            sync_count=0,
            remote_services={}
        )

        self._distributed_config = config
        return config

    @_locked
    def sync_with_remote(self) -> Dict[str, Any]:
        """Synchronize the local registry with the remote backend.

        Attempts a real HTTP request to the configured backend (etcd v3
        or Consul).  If the backend is unreachable, falls back to
        in-process simulation so that the service remains functional
        without an external dependency.

        Returns:
            Dict with sync results including services synced and timestamp.

        Raises:
            ValueError: If distributed mode is not enabled.
        """
        if self._distributed_config is None or not self._distributed_config.enabled:
            raise ValueError("distributed mode is not enabled")

        config = self._distributed_config

        # Build the payload of local services to push
        pushed = {}
        for service_id, service in self.services.items():
            pushed[service_id] = {
                'service_name': service.service_name,
                'service_type': service.service_type,
                'endpoint': service.endpoint,
                'version': service.version,
                'status': service.status.value,
            }

        remote_data: Optional[Dict[str, Any]] = None
        remote_error: Optional[str] = None

        # Attempt real HTTP sync (only to permitted targets)
        if config.endpoints:
            if (self._allow_private_endpoints
                    or _endpoint_target_allowed(config.endpoints[0])):
                remote_data = self._http_sync(config, pushed)
                if remote_data is None:
                    remote_error = 'unreachable'
            else:
                remote_error = 'endpoint refused'

        rejected = 0
        if remote_data is not None:
            if not isinstance(remote_data, dict):
                remote_data, rejected = {}, 1
            clean: Dict[str, Dict[str, str]] = {}
            for remote_id, rdata in list(remote_data.items())[:self._max_services]:
                entry = _validate_remote_entry(remote_id, rdata)
                if entry is None:
                    rejected += 1
                else:
                    clean[remote_id] = entry
            rejected += max(0, len(remote_data) - self._max_services)
            config.remote_services.update(clean)
            source = clean
        else:
            # Fallback: in-process simulation
            source = config.remote_services

        pulled_count = 0
        for remote_id, rdata in list(source.items()):
            if remote_id in self.services:
                continue
            if len(self.services) >= self._max_services:
                break
            entry = _validate_remote_entry(remote_id, rdata)
            if entry is None:
                continue
            self.services[remote_id] = ServiceRegistration(
                service_id=remote_id, metadata={'source': 'remote_sync'},
                **entry)
            # Ownerless locally: an unguessable token nobody holds.
            self._owner_hashes[remote_id] = _hash_token(secrets.token_urlsafe(32))
            pulled_count += 1

        config.remote_services.update(pushed)
        config.last_sync = time.time()
        config.sync_count += 1

        return {
            'backend': config.backend,
            'endpoints': config.endpoints,
            'services_pushed': len(pushed),
            'services_pulled': pulled_count,
            'total_remote_services': len(config.remote_services),
            'sync_count': config.sync_count,
            'synced_at': config.last_sync,
            'remote_error': remote_error,
            'remote_rejected': rejected,
        }

    def _http_sync(self, config: 'DistributedRegistryConfig',
                   payload: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Attempt real HTTP PUT/GET to the backend.

        For etcd: PUT to ``/v3/kv/put`` and GET via ``/v3/kv/range``.
        For Consul: PUT to ``/v1/kv/services`` and GET from the same path.

        Returns:
            Dict of remote services on success, or None on failure.
        """
        endpoint = config.endpoints[0].rstrip('/')

        try:
            if config.backend == 'etcd':
                url = f"{endpoint}/v3/kv/put"
                import base64
                data = json.dumps({
                    'key': base64.b64encode(b'db/services').decode(),
                    'value': base64.b64encode(
                        json.dumps(payload).encode()
                    ).decode(),
                }).encode()
                req = urllib.request.Request(
                    url, data=data, method='POST',
                    headers={'Content-Type': 'application/json'})
                with _OPENER.open(req, timeout=2) as resp:
                    _read_capped(resp)

                # Pull
                range_url = f"{endpoint}/v3/kv/range"
                range_data = json.dumps({
                    'key': base64.b64encode(b'db/services').decode(),
                }).encode()
                range_req = urllib.request.Request(
                    range_url, data=range_data, method='POST',
                    headers={'Content-Type': 'application/json'})
                with _OPENER.open(range_req, timeout=2) as resp:
                    body = json.loads(_read_capped(resp).decode())
                    kvs = body.get('kvs', [])
                    if kvs:
                        value = base64.b64decode(kvs[0].get('value', ''))
                        if len(value) > MAX_REMOTE_RESPONSE_BYTES:
                            return None
                        return json.loads(value)
                return {}

            elif config.backend == 'consul':
                url = f"{endpoint}/v1/kv/db/services"
                data = json.dumps(payload).encode()
                req = urllib.request.Request(
                    url, data=data, method='PUT',
                    headers={'Content-Type': 'application/json'})
                with _OPENER.open(req, timeout=2) as resp:
                    _read_capped(resp)

                # Pull
                get_req = urllib.request.Request(url, method='GET')
                with _OPENER.open(get_req, timeout=2) as resp:
                    body = json.loads(_read_capped(resp).decode())
                    if isinstance(body, list) and body:
                        import base64
                        value = base64.b64decode(body[0].get('Value', ''))
                        if len(value) > MAX_REMOTE_RESPONSE_BYTES:
                            return None
                        return json.loads(value)
                return {}

        except (urllib.error.URLError, OSError, json.JSONDecodeError,
                KeyError, Exception):
            return None  # Fall back to simulation

    # ──────────────────────────────────────────────
    # Service circuit breakers
    # ──────────────────────────────────────────────

    @_locked
    def enable_circuit_breaker(
        self,
        service_name: str,
        failure_threshold: int = 5,
        recovery_timeout: float = 30.0
    ) -> CircuitBreakerConfig:
        """Enable circuit breaker pattern for a service.

        The circuit breaker transitions between three states:
        - CLOSED: Normal operation. Failures are counted.
        - OPEN: After reaching the failure threshold, all calls are rejected.
        - HALF_OPEN: After the recovery timeout, a limited number of test
          calls are allowed. Success resets to CLOSED; failure returns to OPEN.

        Args:
            service_name: The service to protect with a circuit breaker.
            failure_threshold: Number of consecutive failures before opening
                              the circuit. Default: 5.
            recovery_timeout: Seconds to wait before transitioning from
                             OPEN to HALF_OPEN. Default: 30.

        Returns:
            The circuit breaker configuration.

        Raises:
            ValueError: If failure_threshold or recovery_timeout are invalid.
        """
        if failure_threshold <= 0:
            raise ValueError("failure_threshold must be a positive integer")
        if recovery_timeout <= 0:
            raise ValueError("recovery_timeout must be positive")

        config = CircuitBreakerConfig(
            service_name=service_name,
            failure_threshold=failure_threshold,
            recovery_timeout=recovery_timeout,
            state=CircuitBreakerState.CLOSED,
            failure_count=0,
            success_count=0,
            last_state_change=time.time()
        )

        self._circuit_breakers[service_name] = config
        return config

    @_locked
    def record_call(
        self,
        service_name: str,
        success: bool
    ) -> Dict[str, Any]:
        """Record the result of a service call for circuit breaker tracking.

        Updates the circuit breaker state based on the call result:
        - In CLOSED state: failures increment the counter; reaching the
          threshold transitions to OPEN.
        - In HALF_OPEN state: success transitions to CLOSED; failure
          transitions back to OPEN.
        - In OPEN state: calls should be rejected (use is_circuit_open first).

        Args:
            service_name: The service that was called.
            success: Whether the call succeeded.

        Returns:
            Dict with updated circuit breaker state information.

        Raises:
            ValueError: If no circuit breaker is configured for the service.
        """
        if service_name not in self._circuit_breakers:
            raise ValueError("no circuit breaker configured for this service")

        cb = self._circuit_breakers[service_name]
        previous_state = cb.state

        if cb.state == CircuitBreakerState.CLOSED:
            if success:
                cb.success_count += 1
                cb.failure_count = 0  # Reset consecutive failures
            else:
                cb.failure_count += 1
                cb.last_failure_time = time.time()

                if cb.failure_count >= cb.failure_threshold:
                    cb.state = CircuitBreakerState.OPEN
                    cb.last_state_change = time.time()

        elif cb.state == CircuitBreakerState.HALF_OPEN:
            cb.half_open_call_count += 1
            if success:
                # Recovery successful, close the circuit
                cb.state = CircuitBreakerState.CLOSED
                cb.failure_count = 0
                cb.success_count = 1
                cb.half_open_call_count = 0
                cb.last_state_change = time.time()
            else:
                # Recovery failed, reopen the circuit
                cb.state = CircuitBreakerState.OPEN
                cb.failure_count = cb.failure_threshold
                cb.half_open_call_count = 0
                cb.last_failure_time = time.time()
                cb.last_state_change = time.time()

        elif cb.state == CircuitBreakerState.OPEN:
            # Calls in open state should have been blocked, but record anyway
            if not success:
                cb.failure_count += 1
                cb.last_failure_time = time.time()

        return {
            'service_name': service_name,
            'previous_state': previous_state.value,
            'current_state': cb.state.value,
            'failure_count': cb.failure_count,
            'success_count': cb.success_count,
            'success': success,
        }

    @_locked
    def is_circuit_open(self, service_name: str) -> bool:
        """Check if the circuit breaker is open (rejecting calls).

        Also handles automatic transition from OPEN to HALF_OPEN when
        the recovery timeout has elapsed.

        Args:
            service_name: The service to check.

        Returns:
            True if the circuit is open and calls should be rejected.
            False if the circuit is closed or half-open (calls allowed).

        Raises:
            ValueError: If no circuit breaker is configured for the service.
        """
        if service_name not in self._circuit_breakers:
            raise ValueError("no circuit breaker configured for this service")

        cb = self._circuit_breakers[service_name]

        if cb.state == CircuitBreakerState.CLOSED:
            return False

        if cb.state == CircuitBreakerState.OPEN:
            # Check if recovery timeout has elapsed
            elapsed = time.time() - (cb.last_state_change or 0)
            if elapsed >= cb.recovery_timeout:
                # Transition to half-open
                cb.state = CircuitBreakerState.HALF_OPEN
                cb.half_open_call_count = 0
                cb.last_state_change = time.time()
                return False  # Allow test calls in half-open
            return True  # Still open

        # HALF_OPEN: allow calls (limited)
        if cb.state == CircuitBreakerState.HALF_OPEN:
            if cb.half_open_call_count >= cb.half_open_max_calls:
                return True  # Too many test calls, treat as open
            return False

        return False

    # ──────────────────────────────────────────────
    # Service load balancing
    # ──────────────────────────────────────────────

    @_locked
    def enable_load_balancing(
        self,
        service_name: str,
        strategy: str = 'round_robin'
    ) -> LoadBalancerConfig:
        """Enable load balancing for a service.

        Distributes calls across multiple instances of the same service
        using the specified strategy.

        Args:
            service_name: The service to enable load balancing for.
            strategy: Load balancing strategy. One of:
                      'round_robin' - Rotate through instances sequentially.
                      'random' - Select a random instance.
                      'least_connections' - Select the instance with fewest
                                           active connections.
                      Default: 'round_robin'.

        Returns:
            The load balancer configuration.

        Raises:
            ValueError: If strategy is not recognized.
        """
        try:
            strategy_enum = LoadBalancingStrategy(strategy)
        except ValueError:
            raise ValueError(
                "unsupported strategy (supported: least_connections, random, round_robin)"
            )

        # Build instance list from registered services of matching type
        matching_instances = []
        for service_id, service in self.services.items():
            if service.service_name == service_name or service.service_type == service_name:
                matching_instances.append(service_id)

        config = LoadBalancerConfig(
            service_name=service_name,
            strategy=strategy_enum,
            current_index=0,
            connection_counts={sid: 0 for sid in matching_instances}
        )

        self._load_balancers[service_name] = config
        self._service_instances[service_name] = matching_instances
        return config

    @_locked
    def get_instance(self, service_name: str) -> Optional[ServiceRegistration]:
        """Get a service instance based on the load balancing strategy.

        Selects and returns one service instance from the pool using the
        configured strategy.

        Args:
            service_name: The service to get an instance for.

        Returns:
            A ServiceRegistration instance selected by the load balancing
            strategy, or None if no instances are available.

        Raises:
            ValueError: If no load balancer is configured for the service.
        """
        if service_name not in self._load_balancers:
            raise ValueError("no load balancer configured for this service")

        self._expire_stale()
        lb = self._load_balancers[service_name]

        # Refresh instance list from current services
        instances = []
        for service_id, service in self.services.items():
            if service.service_name == service_name or service.service_type == service_name:
                if service.status == ServiceStatus.AVAILABLE:
                    instances.append(service_id)

        if not instances:
            return None

        self._service_instances[service_name] = instances

        # Select instance based on strategy
        selected_id = None

        if lb.strategy == LoadBalancingStrategy.ROUND_ROBIN:
            idx = lb.current_index % len(instances)
            selected_id = instances[idx]
            lb.current_index = idx + 1

        elif lb.strategy == LoadBalancingStrategy.RANDOM:
            selected_id = random.choice(instances)

        elif lb.strategy == LoadBalancingStrategy.LEAST_CONNECTIONS:
            # Initialize connection counts for new instances
            for sid in instances:
                if sid not in lb.connection_counts:
                    lb.connection_counts[sid] = 0

            # Find instance with fewest connections
            min_conn = float('inf')
            for sid in instances:
                conn_count = lb.connection_counts.get(sid, 0)
                if conn_count < min_conn:
                    min_conn = conn_count
                    selected_id = sid

            # Increment connection count for selected instance
            if selected_id:
                lb.connection_counts[selected_id] = lb.connection_counts.get(selected_id, 0) + 1

        if selected_id is None:
            return None

        svc = self.services.get(selected_id)
        return _copy_registration(svc) if svc is not None else None

    @_locked
    def get_stats(self) -> Dict:
        """Get registry statistics (applies heartbeat expiry first)."""
        self._expire_stale()
        stats = {
            "total_services": len(self.services),
            "by_status": {s.value: sum(1 for svc in self.services.values() if svc.status == s) for s in ServiceStatus},
            "circuit_breakers": len(self._circuit_breakers),
            "load_balancers": len(self._load_balancers),
            "distributed_mode": self._distributed_config.backend if self._distributed_config and self._distributed_config.enabled else None,
        }

        # Add circuit breaker states summary
        if self._circuit_breakers:
            cb_states = {}
            for cb in self._circuit_breakers.values():
                state = cb.state.value
                cb_states[state] = cb_states.get(state, 0) + 1
            stats["circuit_breaker_states"] = cb_states

        return stats


def main():
    """Example usage."""
    registry = RegistryService()

    # Register service
    service = ServiceRegistration(
        service_id="storage-001",
        service_name="Storage Service",
        service_type="storage",
        endpoint="localhost:8001",
        version="1.0.0"
    )
    registry.register_service(service)
    print(f"Registered: {service.service_name}")

    # List services
    services = registry.list_services()
    print(f"Total services: {len(services)}")

    # Heartbeat
    registry.heartbeat("storage-001")
    print("Heartbeat updated")

    # Stats
    stats = registry.get_stats()
    print(f"Stats: {stats}")


if __name__ == "__main__":
    main()
