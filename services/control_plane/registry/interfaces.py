"""Registry Service Interface Definitions."""

from abc import ABC, abstractmethod
from typing import Dict, List, Optional, Any
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum


class ServiceStatus(Enum):
    """Service status."""
    AVAILABLE = "available"
    UNAVAILABLE = "unavailable"
    DEGRADED = "degraded"


@dataclass
class ServiceRegistration:
    """Service registration information."""
    service_id: str
    service_name: str
    service_type: str
    endpoint: str
    version: str
    status: ServiceStatus = ServiceStatus.AVAILABLE
    metadata: Dict[str, Any] = field(default_factory=dict)
    registered_at: datetime = None
    last_heartbeat: datetime = None

    def __post_init__(self):
        if self.registered_at is None:
            self.registered_at = datetime.utcnow()
        if self.last_heartbeat is None:
            self.last_heartbeat = datetime.utcnow()


class CircuitBreakerState(Enum):
    """Circuit breaker states."""
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class LoadBalancingStrategy(Enum):
    """Load balancing strategies."""
    ROUND_ROBIN = "round_robin"
    RANDOM = "random"
    LEAST_CONNECTIONS = "least_connections"


@dataclass
class CircuitBreakerConfig:
    """Circuit breaker configuration for a service."""
    service_name: str
    failure_threshold: int = 5
    recovery_timeout: float = 30.0  # seconds
    state: CircuitBreakerState = CircuitBreakerState.CLOSED
    failure_count: int = 0
    success_count: int = 0
    last_failure_time: Optional[float] = None
    last_state_change: Optional[float] = None
    half_open_max_calls: int = 1
    half_open_call_count: int = 0


@dataclass
class LoadBalancerConfig:
    """Load balancer configuration for a service."""
    service_name: str
    strategy: LoadBalancingStrategy = LoadBalancingStrategy.ROUND_ROBIN
    current_index: int = 0
    connection_counts: Dict[str, int] = field(default_factory=dict)


@dataclass
class DistributedRegistryConfig:
    """Distributed registry backend configuration."""
    backend: str  # 'etcd' or 'consul'
    endpoints: list = field(default_factory=list)
    enabled: bool = True
    last_sync: Optional[float] = None
    sync_count: int = 0
    remote_services: Dict[str, Any] = field(default_factory=dict)


class IRegistryService(ABC):
    """Interface for service registry."""

    @abstractmethod
    def register_service(self, service: ServiceRegistration,
                         owner_token: Optional[str] = None) -> str:
        """Register a service; returns its owner token (needed to re-register)."""
        pass

    @abstractmethod
    def deregister_service(self, service_id: str,
                           owner_token: Optional[str] = None) -> bool:
        """Deregister a service (requires its owner token)."""
        pass

    @abstractmethod
    def get_service(self, service_id: str) -> Optional[ServiceRegistration]:
        """Get service by ID."""
        pass

    @abstractmethod
    def list_services(self, service_type: Optional[str] = None) -> List[ServiceRegistration]:
        """List all services, optionally filtered by type."""
        pass

    @abstractmethod
    def heartbeat(self, service_id: str) -> bool:
        """Update service heartbeat."""
        pass

    @abstractmethod
    def update_status(self, service_id: str, status: ServiceStatus) -> bool:
        """Update service status."""
        pass
