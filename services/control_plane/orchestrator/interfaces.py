"""Orchestrator Service Interface Definitions."""

from abc import ABC, abstractmethod
from typing import Dict, List, Optional, Any
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum


class InstanceState(Enum):
    """Database instance states."""
    PROVISIONING = "provisioning"
    STARTING = "starting"
    RUNNING = "running"
    STOPPING = "stopping"
    STOPPED = "stopped"
    FAILED = "failed"
    TERMINATED = "terminated"


class HealthStatus(Enum):
    """Health check status."""
    HEALTHY = "healthy"
    DEGRADED = "degraded"
    UNHEALTHY = "unhealthy"
    UNKNOWN = "unknown"


@dataclass
class InstanceConfig:
    """Configuration for a database instance."""
    instance_id: str
    features: Dict[str, bool]  # Feature flags
    resources: Dict[str, Any]  # Resource allocation (memory, cpu, etc.)
    metadata: Dict[str, Any] = field(default_factory=dict)

    def __post_init__(self):
        if not self.features:
            self.features = {}
        if not self.resources:
            self.resources = {}


@dataclass
class Instance:
    """Database instance information."""
    instance_id: str
    state: InstanceState
    config: InstanceConfig
    health_status: HealthStatus = HealthStatus.UNKNOWN
    created_at: datetime = None
    updated_at: datetime = None
    started_at: Optional[datetime] = None
    stopped_at: Optional[datetime] = None
    metadata: Dict[str, Any] = field(default_factory=dict)
    error_message: Optional[str] = None

    def __post_init__(self):
        if self.created_at is None:
            self.created_at = datetime.utcnow()
        if self.updated_at is None:
            self.updated_at = datetime.utcnow()


@dataclass
class HealthCheck:
    """Health check result."""
    instance_id: str
    status: HealthStatus
    timestamp: datetime
    checks: Dict[str, bool]  # Individual check results
    message: Optional[str] = None
    metrics: Dict[str, Any] = field(default_factory=dict)

    def __post_init__(self):
        if self.timestamp is None:
            self.timestamp = datetime.utcnow()


class DeploymentState(Enum):
    """Deployment states."""
    PENDING = "pending"
    IN_PROGRESS = "in_progress"
    COMPLETED = "completed"
    FAILED = "failed"
    ROLLED_BACK = "rolled_back"


class ScalingAction(Enum):
    """Auto-scaling actions."""
    SCALE_UP = "scale_up"
    SCALE_DOWN = "scale_down"
    NO_CHANGE = "no_change"


@dataclass
class AutoScalingConfig:
    """Auto-scaling configuration."""
    min_instances: int
    max_instances: int
    target_cpu: float = 0.7
    enabled: bool = True
    cooldown_seconds: int = 60
    last_scale_action: Optional[datetime] = None
    current_instance_count: int = 0


@dataclass
class RollingUpdateStatus:
    """Status of a rolling update deployment."""
    deployment_id: str
    new_version: str
    batch_size: int
    state: DeploymentState = DeploymentState.PENDING
    total_instances: int = 0
    updated_instances: int = 0
    batches_completed: int = 0
    total_batches: int = 0
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    error_message: Optional[str] = None


@dataclass
class BlueGreenDeployment:
    """Blue-green deployment status."""
    deployment_id: str
    new_version: str
    state: DeploymentState = DeploymentState.PENDING
    active_environment: str = "blue"  # "blue" or "green"
    blue_version: Optional[str] = None
    green_version: Optional[str] = None
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    traffic_percentage: int = 0  # % of traffic to new version


@dataclass
class RegionConfig:
    """Region configuration for multi-region orchestration."""
    region_name: str
    endpoint: str
    status: str = "active"
    deployed_config: Optional[Dict[str, Any]] = None
    registered_at: datetime = None
    last_deployed_at: Optional[datetime] = None

    def __post_init__(self):
        if self.registered_at is None:
            self.registered_at = datetime.utcnow()


@dataclass
class ContainerDeployment:
    """Container deployment metadata."""
    deployment_id: str
    image: str
    replicas: int
    resources: Dict[str, Any]
    runtime_type: str
    state: DeploymentState = DeploymentState.PENDING
    created_at: datetime = None
    metadata: Dict[str, Any] = field(default_factory=dict)

    def __post_init__(self):
        if self.created_at is None:
            self.created_at = datetime.utcnow()


class IOrchestratorService(ABC):
    """Interface for database instance orchestration."""

    @abstractmethod
    def provision_instance(
        self,
        instance_id: str,
        features: Dict[str, bool],
        resources: Optional[Dict[str, Any]] = None,
        metadata: Optional[Dict[str, Any]] = None
    ) -> Instance:
        """Provision a new database instance."""
        pass

    @abstractmethod
    def start_instance(self, instance_id: str) -> Instance:
        """Start a stopped instance."""
        pass

    @abstractmethod
    def stop_instance(self, instance_id: str) -> Instance:
        """Stop a running instance."""
        pass

    @abstractmethod
    def terminate_instance(self, instance_id: str) -> bool:
        """Terminate and delete an instance."""
        pass

    @abstractmethod
    def get_instance(self, instance_id: str) -> Optional[Instance]:
        """Get instance information."""
        pass

    @abstractmethod
    def list_instances(
        self,
        state: Optional[InstanceState] = None,
        health_status: Optional[HealthStatus] = None
    ) -> List[Instance]:
        """List instances with optional filters."""
        pass

    @abstractmethod
    def update_instance_config(
        self,
        instance_id: str,
        features: Optional[Dict[str, bool]] = None,
        resources: Optional[Dict[str, Any]] = None
    ) -> Instance:
        """Update instance configuration."""
        pass

    @abstractmethod
    def health_check(self, instance_id: str) -> HealthCheck:
        """Perform health check on an instance."""
        pass

    @abstractmethod
    def get_instance_stats(self, instance_id: str) -> Dict[str, Any]:
        """Get instance statistics."""
        pass

    @abstractmethod
    def scale_instance(self, instance_id: str, resources: Dict[str, Any]) -> Instance:
        """Scale instance resources."""
        pass
