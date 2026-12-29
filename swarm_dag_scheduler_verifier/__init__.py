"""DAG cycle, critical-path, role-saturation, and workspace-shard verifier for swarms."""
from .core import (
    DagValidationError,
    RoleSaturationFinding,
    ShardConflict,
    SwarmDagReport,
    TaskScheduleInfo,
    verify_swarm_dag,
)

__version__ = "0.1.0"
__all__ = [
    "DagValidationError",
    "RoleSaturationFinding",
    "ShardConflict",
    "SwarmDagReport",
    "TaskScheduleInfo",
    "verify_swarm_dag",
]
