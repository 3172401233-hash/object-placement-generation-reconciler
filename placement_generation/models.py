"""Domain models for object placement generations and repair tasks.

The package is a deterministic simulator/decision engine.  It never contacts a
real object store, but its state transitions model the ordering and fencing
rules that a production reconciler must enforce.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional


MEBIBYTE = 1024 * 1024


class NodeStatus(str, Enum):
    ONLINE = "ONLINE"
    OFFLINE = "OFFLINE"


class ReplicaStatus(str, Enum):
    PLANNED = "PLANNED"
    COPYING = "COPYING"
    READY = "READY"
    COMMITTED = "COMMITTED"
    STALE = "STALE"
    DELETED = "DELETED"

    def is_durable(self) -> bool:
        return self in (ReplicaStatus.READY, ReplicaStatus.COMMITTED, ReplicaStatus.STALE)


class JobStatus(str, Enum):
    PROPOSED = "PROPOSED"
    ACTIVE = "ACTIVE"
    FENCED = "FENCED"
    COMPLETED = "COMPLETED"
    CANCELLED = "CANCELLED"


class TaskKind(str, Enum):
    RESCUE_WRITE = "RESCUE_WRITE"
    REPAIR_REDUNDANCY = "REPAIR_REDUNDANCY"
    PLANNED_MIGRATION = "PLANNED_MIGRATION"
    MERGE_DUPLICATE = "MERGE_DUPLICATE"
    RETIRE_OLD = "RETIRE_OLD"


class TaskPhase(str, Enum):
    QUEUED = "QUEUED"
    COPYING = "COPYING"
    READY = "READY"
    DONE = "DONE"
    REJECTED = "REJECTED"
    CANCELLED = "CANCELLED"
    FAILED = "FAILED"

    def is_terminal(self) -> bool:
        return self in (
            TaskPhase.DONE,
            TaskPhase.REJECTED,
            TaskPhase.CANCELLED,
            TaskPhase.FAILED,
        )


class RunStatus(str, Enum):
    COMPLETED = "COMPLETED"
    WINDOW_EXCEEDED = "WINDOW_EXCEEDED"
    BUDGET_EXCEEDED = "BUDGET_EXCEEDED"
    INFEASIBLE = "INFEASIBLE"
    INVARIANT_VIOLATION = "INVARIANT_VIOLATION"
    CONFLICT_PRESERVED = "CONFLICT_PRESERVED"


@dataclass
class ResourceLimits:
    """Fixed operational budgets and SLO guards for one maintenance window."""

    maintenance_window_seconds: int = 120
    tick_seconds: int = 1
    migration_bandwidth_limit_bps: int = 12 * MEBIBYTE
    max_active_tasks: int = 8
    max_active_tasks_per_source: int = 2
    metadata_memory_bytes: int = 64 * MEBIBYTE
    replica_factor: int = 3
    min_failure_domains: int = 3
    failure_domain_level: str = "rack"
    capacity_watermark: float = 0.90
    throughput_floor_ratio: float = 0.80
    read_p99_max_ratio: float = 1.15
    baseline_read_p99_ms: float = 20.0
    baseline_ops_per_tick: int = 100
    read_samples_per_tick: int = 20
    service_capacity_ops_per_tick: int = 100
    task_service_units: float = 1.0
    migration_byte_service_units_per_mib: float = 0.25
    slo_safety_factor: float = 0.90
    seed: int = 76337

    @property
    def window_ticks(self) -> int:
        return max(1, int(self.maintenance_window_seconds // max(1, self.tick_seconds)))

    @property
    def bandwidth_bytes_per_tick(self) -> int:
        return max(0, int(self.migration_bandwidth_limit_bps) * max(1, self.tick_seconds))


@dataclass
class Node:
    node_id: str
    host_id: str
    rack_id: str
    zone_id: str
    capacity_bytes: int
    used_bytes: int = 0
    status: NodeStatus = NodeStatus.ONLINE

    def failure_domain(self, level: str) -> str:
        if level == "host":
            return self.host_id
        if level == "rack":
            return self.rack_id
        if level == "zone":
            return self.zone_id
        raise ValueError("unsupported failure domain level: %s" % level)

    @property
    def available(self) -> bool:
        return self.status == NodeStatus.ONLINE

    def reserve(self, size_bytes: int) -> None:
        self.used_bytes += int(size_bytes)

    def release(self, size_bytes: int) -> None:
        self.used_bytes = max(0, self.used_bytes - int(size_bytes))

    def utilization_ratio(self) -> float:
        if self.capacity_bytes <= 0:
            return 1.0
        return self.used_bytes / float(self.capacity_bytes)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "node_id": self.node_id,
            "host_id": self.host_id,
            "rack_id": self.rack_id,
            "zone_id": self.zone_id,
            "capacity_bytes": self.capacity_bytes,
            "used_bytes": self.used_bytes,
            "status": self.status.value,
            "utilization_ratio": round(self.utilization_ratio(), 6),
        }


@dataclass
class ReplicaCopy:
    """One verified or in-progress copy of an object version on a node."""

    copy_id: str
    uid: str
    node_id: str
    digest: str
    size_bytes: int
    generation_id: str
    status: ReplicaStatus = ReplicaStatus.READY
    verified: bool = True
    acknowledged: bool = False
    task_id: Optional[str] = None
    created_tick: int = 0
    committed_tick: Optional[int] = None

    @property
    def durable(self) -> bool:
        return self.verified and self.status.is_durable()

    def to_dict(self) -> Dict[str, Any]:
        return {
            "copy_id": self.copy_id,
            "uid": self.uid,
            "node_id": self.node_id,
            "digest": self.digest,
            "size_bytes": self.size_bytes,
            "generation_id": self.generation_id,
            "status": self.status.value,
            "verified": self.verified,
            "acknowledged": self.acknowledged,
            "task_id": self.task_id,
            "created_tick": self.created_tick,
            "committed_tick": self.committed_tick,
        }


@dataclass
class ObjectVersion:
    uid: str
    key: str
    version_id: str
    digest: str
    size_bytes: int
    copies: List[ReplicaCopy] = field(default_factory=list)
    acknowledged_write: bool = False
    acknowledged_tick: Optional[int] = None
    canonical_digest: Optional[str] = None
    authority_generation_id: Optional[str] = None
    authority_revision: int = 0
    conflict: bool = False
    conflict_resolved: bool = False

    def __post_init__(self) -> None:
        if self.canonical_digest is None:
            self.canonical_digest = self.digest

    def copies_on(self, node_id: str) -> List[ReplicaCopy]:
        return [copy for copy in self.copies if copy.node_id == node_id]

    def durable_copies(self, digest: Optional[str] = None) -> List[ReplicaCopy]:
        result = [copy for copy in self.copies if copy.durable]
        if digest is not None:
            result = [copy for copy in result if copy.digest == digest]
        return result

    def to_dict(self, include_copies: bool = True) -> Dict[str, Any]:
        data: Dict[str, Any] = {
            "uid": self.uid,
            "key": self.key,
            "version_id": self.version_id,
            "digest": self.digest,
            "canonical_digest": self.canonical_digest,
            "size_bytes": self.size_bytes,
            "acknowledged_write": self.acknowledged_write,
            "acknowledged_tick": self.acknowledged_tick,
            "authority_generation_id": self.authority_generation_id,
            "authority_revision": self.authority_revision,
            "conflict": self.conflict,
            "conflict_resolved": self.conflict_resolved,
            "copy_count": len(self.copies),
            "durable_copy_count": len(self.durable_copies()),
        }
        if include_copies:
            data["copies"] = [copy.to_dict() for copy in self.copies]
        return data


@dataclass
class PlacementAssignment:
    uid: str
    key: str
    version_id: str
    digest: str
    size_bytes: int
    target_nodes: List[str]
    generation_id: str
    priority: int = 0

    def metadata_bytes(self) -> int:
        return len(
            repr(
                (
                    self.uid,
                    self.key,
                    self.version_id,
                    self.digest,
                    self.size_bytes,
                    tuple(self.target_nodes),
                    self.generation_id,
                    self.priority,
                )
            ).encode("utf-8")
        ) + 64

    def to_dict(self) -> Dict[str, Any]:
        return {
            "uid": self.uid,
            "key": self.key,
            "version_id": self.version_id,
            "digest": self.digest,
            "size_bytes": self.size_bytes,
            "target_nodes": list(self.target_nodes),
            "generation_id": self.generation_id,
            "priority": self.priority,
        }


@dataclass
class PlacementGeneration:
    generation_id: str
    plan_id: str
    job_id: str
    created_tick: int
    reason: str
    assignments: Dict[str, PlacementAssignment] = field(default_factory=dict)
    placement_groups: Dict[str, List[str]] = field(default_factory=dict)
    fence_epoch: int = 0
    published: bool = False
    published_tick: Optional[int] = None
    current: bool = False
    parent_generation_id: Optional[str] = None

    def metadata_bytes(self) -> int:
        total = 128
        total += len(self.generation_id) + len(self.plan_id) + len(self.job_id) + len(self.reason)
        for assignment in self.assignments.values():
            total += assignment.metadata_bytes()
        for key, nodes in self.placement_groups.items():
            total += len(key.encode("utf-8")) + 32 + sum(len(node) for node in nodes)
        return total

    def to_dict(self) -> Dict[str, Any]:
        return {
            "generation_id": self.generation_id,
            "plan_id": self.plan_id,
            "job_id": self.job_id,
            "created_tick": self.created_tick,
            "reason": self.reason,
            "fence_epoch": self.fence_epoch,
            "published": self.published,
            "published_tick": self.published_tick,
            "current": self.current,
            "parent_generation_id": self.parent_generation_id,
            "assignments": {uid: item.to_dict() for uid, item in self.assignments.items()},
            "placement_groups": {key: list(nodes) for key, nodes in self.placement_groups.items()},
            "metadata_bytes": self.metadata_bytes(),
        }


@dataclass
class RepairJob:
    job_id: str
    generation_id: str
    created_tick: int
    kind: str
    status: JobStatus = JobStatus.ACTIVE
    fence_epoch: int = 0

    def to_dict(self) -> Dict[str, Any]:
        return {
            "job_id": self.job_id,
            "generation_id": self.generation_id,
            "created_tick": self.created_tick,
            "kind": self.kind,
            "status": self.status.value,
            "fence_epoch": self.fence_epoch,
        }


@dataclass
class MigrationTask:
    task_id: str
    uid: str
    generation_id: str
    fence_epoch: int
    kind: TaskKind
    size_bytes: int
    target_node: Optional[str] = None
    source_node: Optional[str] = None
    phase: TaskPhase = TaskPhase.QUEUED
    priority: int = 0
    bytes_transferred: int = 0
    created_tick: int = 0
    completed_tick: Optional[int] = None
    attempts: int = 0
    error: Optional[str] = None
    copy_id: Optional[str] = None

    @property
    def remaining_bytes(self) -> int:
        return max(0, self.size_bytes - self.bytes_transferred)

    @property
    def is_transfer(self) -> bool:
        return self.kind in (
            TaskKind.RESCUE_WRITE,
            TaskKind.REPAIR_REDUNDANCY,
            TaskKind.PLANNED_MIGRATION,
            TaskKind.MERGE_DUPLICATE,
        )

    def to_dict(self) -> Dict[str, Any]:
        return {
            "task_id": self.task_id,
            "uid": self.uid,
            "generation_id": self.generation_id,
            "fence_epoch": self.fence_epoch,
            "kind": self.kind.value,
            "phase": self.phase.value,
            "priority": self.priority,
            "source_node": self.source_node,
            "target_node": self.target_node,
            "size_bytes": self.size_bytes,
            "bytes_transferred": self.bytes_transferred,
            "remaining_bytes": self.remaining_bytes,
            "created_tick": self.created_tick,
            "completed_tick": self.completed_tick,
            "attempts": self.attempts,
            "error": self.error,
            "copy_id": self.copy_id,
        }


@dataclass
class AuthorityClaim:
    """A competing authority declaration emitted by one repair generation."""

    claim_id: str
    uid: str
    generation_id: str
    fence_epoch: int
    node_ids: List[str]
    claimed_tick: int
    digest: str

    def to_dict(self) -> Dict[str, Any]:
        return {
            "claim_id": self.claim_id,
            "uid": self.uid,
            "generation_id": self.generation_id,
            "fence_epoch": self.fence_epoch,
            "node_ids": list(self.node_ids),
            "claimed_tick": self.claimed_tick,
            "digest": self.digest,
        }


@dataclass
class AuthorityRecord:
    uid: str
    key: str
    version_id: str
    digest: str
    generation_id: str
    target_nodes: List[str]
    size_bytes: int
    revision: int
    committed_tick: int
    metadata_bytes: int = 0

    def __post_init__(self) -> None:
        if not self.metadata_bytes:
            self.metadata_bytes = len(
                repr(
                    (
                        self.uid,
                        self.key,
                        self.version_id,
                        self.digest,
                        self.generation_id,
                        tuple(self.target_nodes),
                        self.size_bytes,
                        self.revision,
                        self.committed_tick,
                    )
                ).encode("utf-8")
            ) + 96

    def to_dict(self) -> Dict[str, Any]:
        return {
            "uid": self.uid,
            "key": self.key,
            "version_id": self.version_id,
            "digest": self.digest,
            "generation_id": self.generation_id,
            "target_nodes": list(self.target_nodes),
            "size_bytes": self.size_bytes,
            "revision": self.revision,
            "committed_tick": self.committed_tick,
            "metadata_bytes": self.metadata_bytes,
        }


@dataclass
class AuditEvent:
    tick: int
    time_seconds: int
    event_type: str
    message: str
    details: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "tick": self.tick,
            "time_seconds": self.time_seconds,
            "event_type": self.event_type,
            "message": self.message,
            "details": self.details,
        }
