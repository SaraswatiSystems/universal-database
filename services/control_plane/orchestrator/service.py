"""Orchestrator Service Implementation."""

import math
import os
import re
import signal
import subprocess
import sys
import threading
import uuid
from datetime import datetime
from functools import wraps
from typing import Any, Callable, Dict, List, Optional
import time

from .interfaces import (
    IOrchestratorService,
    Instance,
    InstanceState,
    InstanceConfig,
    HealthStatus,
    HealthCheck,
    AutoScalingConfig,
    ScalingAction,
    DeploymentState,
    RollingUpdateStatus,
    BlueGreenDeployment,
    RegionConfig,
    ContainerDeployment
)


class InvalidStateTransitionError(ValueError):
    """Raised when an instance lifecycle transition is not allowed."""


# Allowed lifecycle transitions: current state -> permitted next states.
VALID_TRANSITIONS: Dict[InstanceState, frozenset] = {
    InstanceState.PROVISIONING: frozenset({InstanceState.STOPPED, InstanceState.FAILED,
                                           InstanceState.TERMINATED}),
    InstanceState.STOPPED: frozenset({InstanceState.STARTING, InstanceState.TERMINATED}),
    InstanceState.FAILED: frozenset({InstanceState.STARTING, InstanceState.TERMINATED}),
    InstanceState.STARTING: frozenset({InstanceState.RUNNING, InstanceState.FAILED}),
    InstanceState.RUNNING: frozenset({InstanceState.STOPPING, InstanceState.FAILED}),
    InstanceState.STOPPING: frozenset({InstanceState.STOPPED, InstanceState.FAILED}),
    InstanceState.TERMINATED: frozenset(),
}


# AUD7-1: instance ids are validated against a strict allowlist at every
# public entry point, and are never placed into code: the child process
# runs a fixed source string and receives the id as an argv element
# (no shell).
_INSTANCE_ID_RE = re.compile(r'[A-Za-z0-9_.-]{1,64}')
_INSTANCE_ID_ERROR = "invalid instance_id: must match ^[A-Za-z0-9_.-]{1,64}$"
_INSTANCE_CHILD_SRC = (
    'import sys, time; '
    'print("Instance " + sys.argv[1] + " running", flush=True); '
    'time.sleep(3600)'
)


def _validate_instance_id(instance_id: Any) -> str:
    """Return ``instance_id`` if it is a safe id, else raise ValueError."""
    if not isinstance(instance_id, str) or \
            _INSTANCE_ID_RE.fullmatch(instance_id) is None:
        raise ValueError(_INSTANCE_ID_ERROR)
    return instance_id


def _spawn_instance_process(instance_id: str) -> subprocess.Popen:
    """Launch the instance child process; the id is passed only as argv."""
    _validate_instance_id(instance_id)
    return subprocess.Popen(
        [sys.executable, '-c', _INSTANCE_CHILD_SRC, instance_id],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, shell=False)


def _synchronized(fn: Callable) -> Callable:
    """Run the method while holding the service's RLock."""
    @wraps(fn)
    def wrapper(self, *args, **kwargs):
        with self._lock:
            return fn(self, *args, **kwargs)
    return wrapper


class OrchestratorService(IOrchestratorService):
    """
    Database instance orchestration service.

    Manages the lifecycle of database instances including provisioning,
    starting, stopping, health monitoring, and resource scaling.
    """

    def __init__(self, process_mode: bool = False):
        """Initialize orchestrator service.

        Args:
            process_mode: When True, ``provision_instance`` launches a
                real Python subprocess and ``stop_instance`` terminates
                it.  When False (default), uses lightweight simulation.
        """
        self._lock = threading.RLock()
        self.instances: Dict[str, Instance] = {}
        self.health_history: Dict[str, List[HealthCheck]] = {}
        self._process_mode = process_mode
        self._managed_processes: Dict[str, subprocess.Popen] = {}

        # Default resources
        self.default_resources = {
            "memory_mb": 1024,
            "cpu_cores": 1,
            "storage_gb": 10,
            "max_connections": 100
        }

        # Auto-scaling
        self._auto_scaling_config: Optional[AutoScalingConfig] = None

        # Deployments
        self._rolling_updates: Dict[str, RollingUpdateStatus] = {}
        self._blue_green_deployments: Dict[str, BlueGreenDeployment] = {}
        self._current_version: str = "1.0.0"

        # Multi-region
        self._regions: Dict[str, RegionConfig] = {}

        # Container runtime
        self._container_runtime: Optional[Dict[str, Any]] = None
        self._container_deployments: Dict[str, ContainerDeployment] = {}

    @_synchronized
    def provision_instance(
        self,
        instance_id: str,
        features: Dict[str, bool],
        resources: Optional[Dict[str, Any]] = None,
        metadata: Optional[Dict[str, Any]] = None
    ) -> Instance:
        """Provision a new database instance."""
        _validate_instance_id(instance_id)
        if instance_id in self.instances:
            raise ValueError(f"Instance {instance_id} already exists")

        # Use default resources if not provided
        if resources is None:
            resources = self.default_resources.copy()
        else:
            # Merge with defaults
            final_resources = self.default_resources.copy()
            final_resources.update(resources)
            resources = final_resources

        # Create configuration
        config = InstanceConfig(
            instance_id=instance_id,
            features=features,
            resources=resources,
            metadata=metadata or {}
        )

        # Create instance
        instance = Instance(
            instance_id=instance_id,
            state=InstanceState.PROVISIONING,
            config=config,
            health_status=HealthStatus.UNKNOWN,
            metadata=metadata or {}
        )

        self.instances[instance_id] = instance
        self.health_history[instance_id] = []

        if self._process_mode:
            # Launch a real Python subprocess for this instance
            try:
                proc = _spawn_instance_process(instance_id)
                self._managed_processes[instance_id] = proc
                instance.metadata['pid'] = proc.pid
            except OSError:
                pass  # Fall back to simulation
        else:
            time.sleep(0.01)  # Simulate provisioning time

        # Transition to stopped state
        self._transition(instance, InstanceState.STOPPED)
        instance.updated_at = datetime.utcnow()

        return instance

    @_synchronized
    def start_instance(self, instance_id: str) -> Instance:
        """Start a stopped instance."""
        instance = self._get_instance_or_raise(instance_id)

        # Transition to starting (only from STOPPED or FAILED)
        self._transition(instance, InstanceState.STARTING)
        instance.updated_at = datetime.utcnow()

        if self._process_mode:
            proc = self._managed_processes.get(instance_id)
            if proc is not None and proc.poll() is not None:
                # Process exited; respawn
                try:
                    proc = _spawn_instance_process(instance_id)
                    self._managed_processes[instance_id] = proc
                    instance.metadata['pid'] = proc.pid
                except OSError:
                    pass
        else:
            time.sleep(0.01)

        # Transition to running
        self._transition(instance, InstanceState.RUNNING)
        instance.started_at = datetime.utcnow()
        instance.updated_at = datetime.utcnow()
        instance.health_status = HealthStatus.HEALTHY
        instance.error_message = None

        return instance

    @_synchronized
    def stop_instance(self, instance_id: str) -> Instance:
        """Stop a running instance."""
        instance = self._get_instance_or_raise(instance_id)

        # Transition to stopping (only from RUNNING)
        self._transition(instance, InstanceState.STOPPING)
        instance.updated_at = datetime.utcnow()

        if self._process_mode:
            proc = self._managed_processes.get(instance_id)
            if proc is not None and proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
        else:
            time.sleep(0.01)

        # Transition to stopped
        self._transition(instance, InstanceState.STOPPED)
        instance.stopped_at = datetime.utcnow()
        instance.updated_at = datetime.utcnow()
        instance.health_status = HealthStatus.UNKNOWN

        return instance

    @_synchronized
    def terminate_instance(self, instance_id: str) -> bool:
        """Terminate and delete an instance.

        Idempotent: returns False (never raises) if the instance is
        unknown or already terminated.
        """
        _validate_instance_id(instance_id)
        instance = self.instances.get(instance_id)
        if instance is None or instance.state == InstanceState.TERMINATED:
            return False

        # Stop if running
        if instance.state == InstanceState.RUNNING:
            self.stop_instance(instance_id)

        # Clean up managed process
        proc = self._managed_processes.pop(instance_id, None)
        if proc is not None and proc.poll() is None:
            proc.kill()
            try:
                proc.wait(timeout=2)
            except subprocess.TimeoutExpired:
                pass

        # Mark as terminated
        self._transition(instance, InstanceState.TERMINATED)
        instance.updated_at = datetime.utcnow()

        # Remove from active instances
        self.instances.pop(instance_id, None)

        # Clean up health history
        self.health_history.pop(instance_id, None)

        return True

    @_synchronized
    def get_instance(self, instance_id: str) -> Optional[Instance]:
        """Get instance information."""
        _validate_instance_id(instance_id)
        return self.instances.get(instance_id)

    @_synchronized
    def list_instances(
        self,
        state: Optional[InstanceState] = None,
        health_status: Optional[HealthStatus] = None
    ) -> List[Instance]:
        """List instances with optional filters."""
        instances = list(self.instances.values())

        if state is not None:
            instances = [i for i in instances if i.state == state]

        if health_status is not None:
            instances = [i for i in instances if i.health_status == health_status]

        return instances

    @_synchronized
    def update_instance_config(
        self,
        instance_id: str,
        features: Optional[Dict[str, bool]] = None,
        resources: Optional[Dict[str, Any]] = None
    ) -> Instance:
        """Update instance configuration."""
        instance = self._get_instance_or_raise(instance_id)

        if features is not None:
            instance.config.features.update(features)

        if resources is not None:
            instance.config.resources.update(resources)

        instance.updated_at = datetime.utcnow()

        return instance

    @_synchronized
    def health_check(self, instance_id: str) -> HealthCheck:
        """Perform health check on an instance."""
        instance = self._get_instance_or_raise(instance_id)

        checks = {}
        overall_status = HealthStatus.HEALTHY

        # Check instance state
        if instance.state == InstanceState.RUNNING:
            checks["state"] = True
        elif instance.state in (InstanceState.STOPPED, InstanceState.STOPPING):
            checks["state"] = False
            overall_status = HealthStatus.UNHEALTHY
        else:
            checks["state"] = False
            overall_status = HealthStatus.DEGRADED

        # Check resource availability
        resources = instance.config.resources
        checks["memory"] = resources.get("memory_mb", 0) > 0
        checks["storage"] = resources.get("storage_gb", 0) > 0

        # Real process health probe when in process mode
        if self._process_mode:
            proc = self._managed_processes.get(instance_id)
            checks["connectivity"] = proc is not None and proc.poll() is None
            checks["responsiveness"] = checks["connectivity"]
        else:
            checks["connectivity"] = instance.state == InstanceState.RUNNING
            checks["responsiveness"] = instance.state == InstanceState.RUNNING

        # Determine overall status
        if not all(checks.values()):
            if instance.state == InstanceState.RUNNING:
                overall_status = HealthStatus.DEGRADED
            else:
                overall_status = HealthStatus.UNHEALTHY

        # Create health check result
        health_check = HealthCheck(
            instance_id=instance_id,
            status=overall_status,
            timestamp=datetime.utcnow(),
            checks=checks,
            message=f"Instance is {instance.state.value}",
            metrics={
                "uptime_seconds": self._get_uptime(instance),
                "state": instance.state.value
            }
        )

        # Update instance health status
        instance.health_status = overall_status

        # Store in history
        self.health_history[instance_id].append(health_check)

        # Keep only last 100 health checks
        if len(self.health_history[instance_id]) > 100:
            self.health_history[instance_id] = self.health_history[instance_id][-100:]

        return health_check

    @_synchronized
    def get_instance_stats(self, instance_id: str) -> Dict[str, Any]:
        """Get instance statistics."""
        instance = self._get_instance_or_raise(instance_id)

        stats = {
            "instance_id": instance_id,
            "state": instance.state.value,
            "health_status": instance.health_status.value,
            "uptime_seconds": self._get_uptime(instance),
            "created_at": instance.created_at.isoformat(),
            "features_enabled": sum(1 for v in instance.config.features.values() if v),
            "total_features": len(instance.config.features),
            "resources": instance.config.resources.copy()
        }

        # Add health history summary
        if instance_id in self.health_history:
            recent_checks = self.health_history[instance_id][-10:]
            if recent_checks:
                healthy_count = sum(1 for c in recent_checks if c.status == HealthStatus.HEALTHY)
                stats["health_percentage"] = (healthy_count / len(recent_checks)) * 100

        return stats

    @_synchronized
    def scale_instance(self, instance_id: str, resources: Dict[str, Any]) -> Instance:
        """Scale instance resources."""
        instance = self._get_instance_or_raise(instance_id)

        # Validate resources
        valid_keys = {"memory_mb", "cpu_cores", "storage_gb", "max_connections"}
        invalid_keys = set(resources.keys()) - valid_keys

        if invalid_keys:
            raise ValueError(f"Invalid resource keys: {invalid_keys}")

        # Update resources
        instance.config.resources.update(resources)
        instance.updated_at = datetime.utcnow()

        # If instance is running, mark as degraded temporarily (simulating scaling)
        if instance.state == InstanceState.RUNNING:
            instance.health_status = HealthStatus.DEGRADED
            # In a real implementation, resources would be scaled here
            time.sleep(0.01)
            instance.health_status = HealthStatus.HEALTHY

        return instance

    # ──────────────────────────────────────────────
    # Auto-scaling based on load
    # ──────────────────────────────────────────────

    @_synchronized
    def enable_auto_scaling(
        self,
        min_instances: int,
        max_instances: int,
        target_cpu: float = 0.7
    ) -> AutoScalingConfig:
        """Enable auto-scaling based on load.

        Configures the orchestrator to automatically scale instances up or
        down based on CPU load relative to a target threshold.

        Args:
            min_instances: Minimum number of running instances.
            max_instances: Maximum number of running instances.
            target_cpu: Target CPU utilization threshold (0.0 to 1.0).
                        When load exceeds this, scale up. Default: 0.7.

        Returns:
            The auto-scaling configuration.

        Raises:
            ValueError: If min_instances > max_instances, or target_cpu is
                        out of range, or values are non-positive.
        """
        if min_instances <= 0:
            raise ValueError("min_instances must be a positive integer")
        if max_instances <= 0:
            raise ValueError("max_instances must be a positive integer")
        if min_instances > max_instances:
            raise ValueError("min_instances cannot exceed max_instances")
        if not (0.0 < target_cpu <= 1.0):
            raise ValueError("target_cpu must be between 0.0 (exclusive) and 1.0 (inclusive)")

        # Count current running instances
        running = [i for i in self.instances.values() if i.state == InstanceState.RUNNING]

        config = AutoScalingConfig(
            min_instances=min_instances,
            max_instances=max_instances,
            target_cpu=target_cpu,
            enabled=True,
            current_instance_count=len(running)
        )

        self._auto_scaling_config = config
        return config

    @_synchronized
    def evaluate_scaling(
        self,
        current_load: float
    ) -> Dict[str, Any]:
        """Evaluate whether to scale up or down based on current load.

        Compares the current load against the auto-scaling target CPU
        threshold and the current number of instances to produce a
        scaling recommendation.

        Args:
            current_load: Current CPU utilization (0.0 to 1.0).

        Returns:
            Dict containing:
                - action: 'scale_up', 'scale_down', or 'no_change'.
                - current_instances: Current number of running instances.
                - recommended_instances: Recommended number of instances.
                - reason: Human-readable explanation of the decision.

        Raises:
            ValueError: If auto-scaling is not enabled or load is out of range.
        """
        if self._auto_scaling_config is None or not self._auto_scaling_config.enabled:
            raise ValueError("Auto-scaling is not enabled")

        if not (0.0 <= current_load <= 1.0):
            raise ValueError("current_load must be between 0.0 and 1.0")

        config = self._auto_scaling_config
        running = [i for i in self.instances.values() if i.state == InstanceState.RUNNING]
        current_count = len(running)
        config.current_instance_count = current_count

        # Calculate desired instance count
        if current_count == 0:
            desired = config.min_instances
        else:
            # Scale based on ratio of current load to target
            ratio = current_load / config.target_cpu
            desired = max(1, math.ceil(current_count * ratio))

        # Clamp to min/max
        desired = max(config.min_instances, min(config.max_instances, desired))

        if desired > current_count:
            action = ScalingAction.SCALE_UP
            reason = (
                f"Load {current_load:.2f} exceeds target {config.target_cpu:.2f}; "
                f"scaling from {current_count} to {desired} instances"
            )
        elif desired < current_count:
            action = ScalingAction.SCALE_DOWN
            reason = (
                f"Load {current_load:.2f} below target {config.target_cpu:.2f}; "
                f"scaling from {current_count} to {desired} instances"
            )
        else:
            action = ScalingAction.NO_CHANGE
            reason = (
                f"Load {current_load:.2f} is within acceptable range; "
                f"maintaining {current_count} instances"
            )

        config.last_scale_action = datetime.utcnow()

        return {
            'action': action.value,
            'current_instances': current_count,
            'recommended_instances': desired,
            'current_load': current_load,
            'target_cpu': config.target_cpu,
            'reason': reason,
        }

    # ──────────────────────────────────────────────
    # Rolling updates / blue-green deployments
    # ──────────────────────────────────────────────

    @_synchronized
    def start_rolling_update(
        self,
        new_version: str,
        batch_size: int = 1
    ) -> RollingUpdateStatus:
        """Start a rolling update deployment.

        Simulates updating instances in batches to a new version. Each batch
        of instances is updated before proceeding to the next.

        Args:
            new_version: The version to deploy.
            batch_size: Number of instances to update per batch (default: 1).

        Returns:
            RollingUpdateStatus tracking the deployment progress.

        Raises:
            ValueError: If no running instances are available or batch_size
                        is invalid.
        """
        if batch_size <= 0:
            raise ValueError("batch_size must be a positive integer")

        running = [i for i in self.instances.values() if i.state == InstanceState.RUNNING]
        if not running:
            raise ValueError("No running instances available for rolling update")

        total_instances = len(running)
        total_batches = math.ceil(total_instances / batch_size)

        deployment_id = f"rolling_{uuid.uuid4().hex[:8]}"

        status = RollingUpdateStatus(
            deployment_id=deployment_id,
            new_version=new_version,
            batch_size=batch_size,
            state=DeploymentState.IN_PROGRESS,
            total_instances=total_instances,
            updated_instances=0,
            batches_completed=0,
            total_batches=total_batches,
            started_at=datetime.utcnow()
        )

        # Simulate the rolling update
        for batch_idx in range(total_batches):
            batch_start = batch_idx * batch_size
            batch_end = min(batch_start + batch_size, total_instances)
            batch_instances = running[batch_start:batch_end]

            for instance in batch_instances:
                # Simulate update: mark instance metadata with new version
                instance.metadata['version'] = new_version
                instance.metadata['last_updated'] = datetime.utcnow().isoformat()
                instance.updated_at = datetime.utcnow()
                status.updated_instances += 1

            status.batches_completed += 1

        status.state = DeploymentState.COMPLETED
        status.completed_at = datetime.utcnow()
        self._current_version = new_version

        self._rolling_updates[deployment_id] = status
        return status

    @_synchronized
    def start_blue_green_deploy(
        self,
        new_version: str
    ) -> BlueGreenDeployment:
        """Start a blue-green deployment.

        Creates a new deployment where the "green" environment is prepared
        with the new version while "blue" continues serving traffic.
        Once verified, traffic can be switched.

        Args:
            new_version: The version to deploy to the new environment.

        Returns:
            BlueGreenDeployment tracking the deployment status.
        """
        deployment_id = f"bg_{uuid.uuid4().hex[:8]}"

        deployment = BlueGreenDeployment(
            deployment_id=deployment_id,
            new_version=new_version,
            state=DeploymentState.IN_PROGRESS,
            active_environment="blue",
            blue_version=self._current_version,
            green_version=new_version,
            started_at=datetime.utcnow(),
            traffic_percentage=0
        )

        # Simulate deployment stages:
        # 1. Deploy to green (inactive) environment
        deployment.traffic_percentage = 0

        # 2. Simulate canary: route some traffic to green
        deployment.traffic_percentage = 10

        # 3. Complete switch: all traffic to green
        deployment.traffic_percentage = 100
        deployment.active_environment = "green"
        deployment.state = DeploymentState.COMPLETED
        deployment.completed_at = datetime.utcnow()

        self._current_version = new_version

        # Update all running instances with new version
        for instance in self.instances.values():
            if instance.state == InstanceState.RUNNING:
                instance.metadata['version'] = new_version
                instance.metadata['deployment'] = 'blue-green'
                instance.updated_at = datetime.utcnow()

        self._blue_green_deployments[deployment_id] = deployment
        return deployment

    # ──────────────────────────────────────────────
    # Multi-region orchestration
    # ──────────────────────────────────────────────

    @_synchronized
    def register_region(
        self,
        region_name: str,
        endpoint: str
    ) -> RegionConfig:
        """Register a region for multi-region orchestration.

        Args:
            region_name: Unique name for the region (e.g., 'us-east-1').
            endpoint: Network endpoint for the region.

        Returns:
            The registered region configuration.

        Raises:
            ValueError: If region is already registered.
        """
        if region_name in self._regions:
            raise ValueError(f"Region '{region_name}' is already registered")

        region = RegionConfig(
            region_name=region_name,
            endpoint=endpoint,
            status="active"
        )

        self._regions[region_name] = region
        return region

    @_synchronized
    def deploy_to_region(
        self,
        region_name: str,
        config: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Deploy configuration to a specific region.

        Simulates deploying database configuration (instances, settings,
        replication config) to a registered region.

        Args:
            region_name: The region to deploy to.
            config: Deployment configuration dict containing instance
                    settings, features, and resources.

        Returns:
            Dict with deployment result including region, status, and
            deployment timestamp.

        Raises:
            ValueError: If region is not registered or is not active.
        """
        if region_name not in self._regions:
            raise ValueError(f"Region '{region_name}' is not registered")

        region = self._regions[region_name]
        if region.status != "active":
            raise ValueError(f"Region '{region_name}' is not active (status: {region.status})")

        # Store the deployed config
        region.deployed_config = config.copy()
        region.last_deployed_at = datetime.utcnow()

        return {
            'region_name': region_name,
            'endpoint': region.endpoint,
            'status': 'deployed',
            'config': config,
            'deployed_at': region.last_deployed_at.isoformat(),
            'version': self._current_version,
        }

    # ──────────────────────────────────────────────
    # Container / Kubernetes integration
    # ──────────────────────────────────────────────

    @_synchronized
    def register_container_runtime(
        self,
        runtime_type: str,
        config: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Register a container runtime for deployment.

        Args:
            runtime_type: Container runtime type (e.g., 'docker', 'kubernetes',
                          'containerd').
            config: Runtime configuration (e.g., API endpoint, namespace,
                    credentials path).

        Returns:
            The registered runtime configuration.

        Raises:
            ValueError: If a runtime is already registered or runtime_type
                        is not recognized.
        """
        valid_runtimes = {'docker', 'kubernetes', 'containerd', 'podman'}
        if runtime_type not in valid_runtimes:
            raise ValueError(
                f"Unsupported runtime type '{runtime_type}'. "
                f"Supported: {sorted(valid_runtimes)}"
            )

        if self._container_runtime is not None:
            raise ValueError("A container runtime is already registered")

        runtime_config = {
            'runtime_type': runtime_type,
            'config': config,
            'registered_at': datetime.utcnow().isoformat(),
            'status': 'connected',
        }

        self._container_runtime = runtime_config
        return runtime_config

    @_synchronized
    def deploy_container(
        self,
        image: str,
        replicas: int = 1,
        resources: Optional[Dict[str, Any]] = None
    ) -> ContainerDeployment:
        """Deploy a containerized database instance.

        Creates container deployment metadata and simulates scheduling
        the containers.

        Args:
            image: Container image name (e.g., 'mydb:latest').
            replicas: Number of replicas to deploy (default: 1).
            resources: Resource requirements per container (e.g.,
                       {'cpu': '500m', 'memory': '512Mi'}).

        Returns:
            ContainerDeployment with deployment metadata and status.

        Raises:
            ValueError: If no container runtime is registered, replicas is
                        invalid, or image is empty.
        """
        if self._container_runtime is None:
            raise ValueError("No container runtime is registered")

        if not image:
            raise ValueError("Image name cannot be empty")

        if replicas <= 0:
            raise ValueError("Replicas must be a positive integer")

        if resources is None:
            resources = {
                'cpu': '250m',
                'memory': '256Mi',
                'storage': '1Gi',
            }

        deployment_id = f"container_{uuid.uuid4().hex[:8]}"

        deployment = ContainerDeployment(
            deployment_id=deployment_id,
            image=image,
            replicas=replicas,
            resources=resources,
            runtime_type=self._container_runtime['runtime_type'],
            state=DeploymentState.IN_PROGRESS,
            metadata={
                'runtime_config': self._container_runtime['config'],
                'labels': {
                    'app': 'database',
                    'version': self._current_version,
                },
                'pod_statuses': [],
            }
        )

        # Simulate container creation
        for i in range(replicas):
            pod_status = {
                'pod_name': f"{deployment_id}-pod-{i}",
                'status': 'Running',
                'image': image,
                'restart_count': 0,
                'started_at': datetime.utcnow().isoformat(),
            }
            deployment.metadata['pod_statuses'].append(pod_status)

        deployment.state = DeploymentState.COMPLETED

        self._container_deployments[deployment_id] = deployment
        return deployment

    def _transition(self, instance: Instance, new_state: InstanceState) -> None:
        """Move ``instance`` to ``new_state`` or raise InvalidStateTransitionError."""
        current = instance.state
        if new_state not in VALID_TRANSITIONS.get(current, frozenset()):
            raise InvalidStateTransitionError(
                f"Invalid transition for instance {instance.instance_id}: "
                f"{current.value} -> {new_state.value}"
            )
        instance.state = new_state

    def _get_instance_or_raise(self, instance_id: str) -> Instance:
        """Get instance or raise ValueError."""
        _validate_instance_id(instance_id)
        if instance_id not in self.instances:
            raise ValueError(f"Instance {instance_id} not found")
        return self.instances[instance_id]

    def _get_uptime(self, instance: Instance) -> float:
        """Get instance uptime in seconds."""
        if instance.state != InstanceState.RUNNING or instance.started_at is None:
            return 0.0

        return (datetime.utcnow() - instance.started_at).total_seconds()

    @_synchronized
    def get_stats(self) -> Dict[str, Any]:
        """Get orchestrator statistics."""
        states = {}
        health_statuses = {}

        for instance in self.instances.values():
            state_key = instance.state.value
            health_key = instance.health_status.value

            states[state_key] = states.get(state_key, 0) + 1
            health_statuses[health_key] = health_statuses.get(health_key, 0) + 1

        return {
            "total_instances": len(self.instances),
            "by_state": states,
            "by_health": health_statuses,
            "total_health_checks": sum(len(h) for h in self.health_history.values()),
            "auto_scaling_enabled": self._auto_scaling_config is not None and self._auto_scaling_config.enabled,
            "rolling_updates": len(self._rolling_updates),
            "blue_green_deployments": len(self._blue_green_deployments),
            "regions": len(self._regions),
            "container_runtime": self._container_runtime['runtime_type'] if self._container_runtime else None,
            "container_deployments": len(self._container_deployments),
            "current_version": self._current_version,
        }


def main():
    """Example usage of Orchestrator Service."""
    orchestrator = OrchestratorService()

    # Provision instances
    instance1 = orchestrator.provision_instance(
        instance_id="db-001",
        features={"cache": True, "replication": False},
        resources={"memory_mb": 2048, "cpu_cores": 2}
    )
    print(f"Provisioned instance: {instance1.instance_id}, state: {instance1.state.value}")

    instance2 = orchestrator.provision_instance(
        instance_id="db-002",
        features={"cache": True, "replication": True, "sharding": True},
        resources={"memory_mb": 4096, "cpu_cores": 4}
    )
    print(f"Provisioned instance: {instance2.instance_id}, state: {instance2.state.value}")

    # Start instance
    instance1 = orchestrator.start_instance("db-001")
    print(f"Started instance: {instance1.instance_id}, state: {instance1.state.value}")

    # Health check
    health = orchestrator.health_check("db-001")
    print(f"Health check: {health.status.value}, checks: {health.checks}")

    # Get stats
    stats = orchestrator.get_instance_stats("db-001")
    print(f"Instance stats: {stats}")

    # Scale instance
    instance1 = orchestrator.scale_instance("db-001", {"memory_mb": 4096, "cpu_cores": 4})
    print(f"Scaled instance: {instance1.config.resources}")

    # List instances
    running_instances = orchestrator.list_instances(state=InstanceState.RUNNING)
    print(f"Running instances: {len(running_instances)}")

    # Orchestrator stats
    orch_stats = orchestrator.get_stats()
    print(f"Orchestrator stats: {orch_stats}")


if __name__ == "__main__":
    main()
