# Execution Layer (compatibility wrapper)

from services.data_plane.core.execution.interface import ExecutionService as ExecutionEngine
from services.data_plane.core.execution.local import InProcessExecutionService as BasicExecution
