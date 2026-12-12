"""
Observability Module (Data Plane stub)

Empty placeholder: this package provides no metrics, tracing or logging
API. Use services.control_plane.observability (ObservabilityService,
InProcessObservabilityService, DistributedTracer) instead.
"""

from .interfaces import ServiceInterface

__all__ = [
    'ServiceInterface',
]
