"""Object placement generation reconciler (deterministic simulator)."""

from .errors import (
    FenceViolation,
    InfeasiblePlacement,
    MetadataBudgetExceeded,
    PlacementGenerationError,
    RedundancyViolation,
)
from .models import (
    AuthorityClaim,
    AuthorityRecord,
    MigrationTask,
    Node,
    NodeStatus,
    ObjectVersion,
    PlacementGeneration,
    ReplicaCopy,
    ResourceLimits,
    TaskKind,
    TaskPhase,
)
from .reconciler import ReconciliationReport, ReconciliationOrchestrator
from .scenario import NarrativeScenario, build_narrative_scenario, run_default_acceptance

__all__ = [
    "AuthorityClaim",
    "AuthorityRecord",
    "FenceViolation",
    "InfeasiblePlacement",
    "MetadataBudgetExceeded",
    "MigrationTask",
    "NarrativeScenario",
    "Node",
    "NodeStatus",
    "ObjectVersion",
    "PlacementGeneration",
    "PlacementGenerationError",
    "ReconciliationOrchestrator",
    "ReconciliationReport",
    "RedundancyViolation",
    "ReplicaCopy",
    "ResourceLimits",
    "TaskKind",
    "TaskPhase",
    "build_narrative_scenario",
    "run_default_acceptance",
]
