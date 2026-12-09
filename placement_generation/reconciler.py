"""Generation-fenced reconciliation for concurrent object repair plans.

The orchestrator is a deterministic in-memory engine.  It models the dangerous
overlap described in the task and resolves it with four rules:

1. A later published placement generation owns the metadata fence epoch.
2. Every acknowledged write is inventoried and copied into the current
   generation before any old replica is removed.
3. Placement changes use add-before-delete and failure-domain gates.
4. Migration is scheduled under hard task/bandwidth/memory/window budgets and
   an adaptive foreground SLO guard.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Sequence

from .errors import (
    FenceViolation,
    InfeasiblePlacement,
    MetadataBudgetExceeded,
    PlacementGenerationError,
    RedundancyViolation,
)
from .metadata import MetadataStore
from .models import (
    AuditEvent,
    AuthorityClaim,
    AuthorityRecord,
    JobStatus,
    MigrationTask,
    Node,
    ObjectVersion,
    PlacementAssignment,
    PlacementGeneration,
    ReplicaCopy,
    ReplicaStatus,
    RepairJob,
    ResourceLimits,
    RunStatus,
    TaskKind,
    TaskPhase,
)
from .slo import SLOThrottler, TickMetric, WorkloadMonitor
from .topology import deletion_is_safe, redundancy_state, select_placement, validate_target_set


@dataclass
class ReconciliationReport:
    success: bool
    status: str
    reason: Optional[str] = None
    ticks_elapsed: int = 0
    window_ticks: int = 0
    current_generation_id: Optional[str] = None
    metadata_epoch: int = 0
    objects_total: int = 0
    objects_authoritative: int = 0
    acknowledged_writes: int = 0
    recovered_writes: int = 0
    merged_duplicate_versions: int = 0
    content_conflicts_preserved: int = 0
    authority_claims_resolved: int = 0
    tasks_total: int = 0
    tasks_completed: int = 0
    tasks_rejected: int = 0
    tasks_cancelled: int = 0
    tasks_failed: int = 0
    tasks_queued: int = 0
    tasks_copying: int = 0
    bytes_migrated: int = 0
    copies_retired: int = 0
    fence_rejections: int = 0
    redundancy_violations: int = 0
    min_durable_replicas: int = 0
    min_live_failure_domains: int = 0
    required_replicas: int = 3
    required_failure_domains: int = 3
    bandwidth_peak_bytes_per_tick: int = 0
    bandwidth_limit_bytes_per_tick: int = 0
    peak_active_tasks: int = 0
    max_active_tasks: int = 0
    metadata_memory_peak_bytes: int = 0
    metadata_memory_limit_bytes: int = 0
    budget_ok: Dict[str, bool] = field(default_factory=dict)
    slo: Dict[str, float] = field(default_factory=dict)
    slo_ok: bool = False
    invariants: Dict[str, bool] = field(default_factory=dict)
    unresolved: List[str] = field(default_factory=list)
    final_authority: List[Dict[str, Any]] = field(default_factory=list)
    tick_metrics: List[Dict[str, Any]] = field(default_factory=list)
    audit_events: List[Dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "success": self.success,
            "status": self.status,
            "reason": self.reason,
            "ticks_elapsed": self.ticks_elapsed,
            "window_ticks": self.window_ticks,
            "current_generation_id": self.current_generation_id,
            "metadata_epoch": self.metadata_epoch,
            "objects_total": self.objects_total,
            "objects_authoritative": self.objects_authoritative,
            "acknowledged_writes": self.acknowledged_writes,
            "recovered_writes": self.recovered_writes,
            "merged_duplicate_versions": self.merged_duplicate_versions,
            "content_conflicts_preserved": self.content_conflicts_preserved,
            "authority_claims_resolved": self.authority_claims_resolved,
            "tasks": {
                "total": self.tasks_total,
                "completed": self.tasks_completed,
                "rejected": self.tasks_rejected,
                "cancelled": self.tasks_cancelled,
                "failed": self.tasks_failed,
                "queued": self.tasks_queued,
                "copying": self.tasks_copying,
            },
            "bytes_migrated": self.bytes_migrated,
            "copies_retired": self.copies_retired,
            "fence_rejections": self.fence_rejections,
            "redundancy_violations": self.redundancy_violations,
            "redundancy_floor": {
                "min_durable_replicas": self.min_durable_replicas,
                "min_live_failure_domains": self.min_live_failure_domains,
                "required_replicas": self.required_replicas,
                "required_failure_domains": self.required_failure_domains,
            },
            "budget": {
                "bandwidth_peak_bytes_per_tick": self.bandwidth_peak_bytes_per_tick,
                "bandwidth_limit_bytes_per_tick": self.bandwidth_limit_bytes_per_tick,
                "peak_active_tasks": self.peak_active_tasks,
                "max_active_tasks": self.max_active_tasks,
                "metadata_memory_peak_bytes": self.metadata_memory_peak_bytes,
                "metadata_memory_limit_bytes": self.metadata_memory_limit_bytes,
                "checks": self.budget_ok,
            },
            "slo": self.slo,
            "slo_ok": self.slo_ok,
            "invariants": self.invariants,
            "unresolved": self.unresolved,
            "final_authority": self.final_authority,
            "tick_metrics": self.tick_metrics,
            "audit_events": self.audit_events,
        }


class ReconciliationOrchestrator:
    """Run one bounded reconciliation pass over a simulated object cluster."""

    def __init__(
        self,
        limits: Optional[ResourceLimits] = None,
        nodes: Sequence[Node] = (),
        versions: Sequence[ObjectVersion] = (),
        generations: Sequence[PlacementGeneration] = (),
        jobs: Sequence[RepairJob] = (),
        tasks: Sequence[MigrationTask] = (),
        claims: Sequence[AuthorityClaim] = (),
        metadata: Optional[MetadataStore] = None,
        seed: Optional[int] = None,
    ):
        self.limits = limits or ResourceLimits()
        self.nodes: Dict[str, Node] = {node.node_id: node for node in nodes}
        self.versions: Dict[str, ObjectVersion] = {version.uid: version for version in versions}
        self.generations: Dict[str, PlacementGeneration] = {
            generation.generation_id: generation for generation in generations
        }
        self.jobs: Dict[str, RepairJob] = {job.job_id: job for job in jobs}
        self.tasks: Dict[str, MigrationTask] = {task.task_id: task for task in tasks}
        self.claims: List[AuthorityClaim] = list(claims)
        self.metadata = metadata or MetadataStore(self.limits)
        self.metadata.bind_generation_registry(self.generations)

        self.workload = WorkloadMonitor(self.limits, seed=seed)
        self.throttler = SLOThrottler(self.limits)
        self.audit: List[AuditEvent] = []
        self.tick_metrics: List[TickMetric] = []
        self.planned_placements: Dict[str, List[str]] = {}
        self.conflict_originals: List[ObjectVersion] = []

        self.tick = 0
        self._task_sequence = 0
        self.bytes_migrated = 0
        self.tasks_created_in_run = 0
        self.copies_retired = 0
        self.fence_rejections = 0
        self.redundancy_violations = 0
        self.objects_authoritative = 0
        self.recovered_writes = 0
        self.merged_duplicate_versions = 0
        self.content_conflicts_preserved = 0
        self.claims_resolved = 0
        self.min_durable_replicas = self.limits.replica_factor
        self.min_live_failure_domains = self.limits.min_failure_domains
        self.initial_object_count = len(self.versions)

    # ------------------------------------------------------------------ utils
    def log(self, event_type: str, message: str, **details: Any) -> None:
        self.audit.append(
            AuditEvent(
                tick=self.tick,
                time_seconds=self.tick * self.limits.tick_seconds,
                event_type=event_type,
                message=message,
                details=details,
            )
        )

    def _new_task_id(self, prefix: str = "R") -> str:
        self._task_sequence += 1
        return "%s-%04d" % (prefix, self._task_sequence)

    def current_generation(self) -> PlacementGeneration:
        current_id = self.metadata.current_generation_id
        if current_id is None or current_id not in self.generations:
            raise InfeasiblePlacement("metadata has no published current placement generation")
        return self.generations[current_id]

    def _priority_for(self, version: ObjectVersion) -> int:
        if version.acknowledged_write:
            return 100
        if version.conflict:
            return 90
        return 10

    def _find_canonical_copy(
        self, version: ObjectVersion, node_id: str, digest: Optional[str] = None
    ) -> Optional[ReplicaCopy]:
        wanted_digest = digest or version.canonical_digest or version.digest
        matches = [
            copy
            for copy in version.copies
            if copy.node_id == node_id and copy.durable and copy.digest == wanted_digest
        ]
        if not matches:
            return None
        return sorted(matches, key=lambda copy: (copy.created_tick, copy.copy_id))[-1]

    def _choose_source(
        self, version: ObjectVersion, canonical_digest: str, target_node: str
    ) -> str:
        candidates = [
            copy
            for copy in version.durable_copies(canonical_digest)
            if copy.node_id != target_node and self.nodes.get(copy.node_id) is not None
            and self.nodes[copy.node_id].available
        ]
        if not candidates:
            raise InfeasiblePlacement(
                "object %s has no verified source replica for target %s"
                % (version.uid, target_node)
            )
        candidates.sort(
            key=lambda copy: (
                self.nodes[copy.node_id].utilization_ratio(),
                copy.node_id,
                copy.copy_id,
            )
        )
        return candidates[0].node_id

    def _placement_usable(self, node_ids: Sequence[str], size_bytes: int) -> bool:
        try:
            validate_target_set(self.nodes, node_ids, self.limits, size_bytes, check_capacity=False)
            return True
        except InfeasiblePlacement:
            return False

    def _resolve_desired_nodes(self, version: ObjectVersion) -> List[str]:
        current = self.current_generation()
        assignment = current.assignments.get(version.uid)
        if assignment is not None and self._placement_usable(assignment.target_nodes, version.size_bytes):
            return list(assignment.target_nodes)

        group = current.placement_groups.get(version.key)
        if group is not None and self._placement_usable(group, version.size_bytes):
            return list(group)

        copy_nodes = [copy.node_id for copy in version.durable_copies(version.canonical_digest)]
        return select_placement(
            self.nodes.values(),
            version.size_bytes,
            self.limits,
            preferred_node_ids=copy_nodes,
        )

    def _add_current_assignment(self, version: ObjectVersion, desired: List[str]) -> None:
        current = self.current_generation()
        if version.uid in current.assignments:
            return
        assignment = PlacementAssignment(
            uid=version.uid,
            key=version.key,
            version_id=version.version_id,
            digest=version.canonical_digest or version.digest,
            size_bytes=version.size_bytes,
            target_nodes=list(desired),
            generation_id=current.generation_id,
            priority=self._priority_for(version),
        )
        current.assignments[version.uid] = assignment
        self.metadata.reserve_additional_bytes(assignment.metadata_bytes())
        self.log(
            "CURRENT_PLAN_EXTENDED",
            "recovered version %s is bound to current generation %s"
            % (version.uid, current.generation_id),
            uid=version.uid,
            generation_id=current.generation_id,
            target_nodes=desired,
        )

    # ------------------------------------------------------------- main entry
    def run(self) -> ReconciliationReport:
        try:
            self.log(
                "RECONCILIATION_START",
                "starting bounded placement-generation reconciliation",
                limits=self.limits.to_dict() if hasattr(self.limits, "to_dict") else None,
            )
            self._resolve_content_conflicts()
            self._begin_fence_sweep()
            self._plan_unified_repair()
            complete = self._run_loop()
            report = self._build_report(complete=complete)
            if not complete:
                report.status = RunStatus.WINDOW_EXCEEDED.value
                report.success = False
                report.reason = "repair did not reach a safe terminal state within %d ticks" % self.limits.window_ticks
            elif not report.budget_ok.get("all", False):
                report.status = RunStatus.BUDGET_EXCEEDED.value
                report.success = False
                report.reason = "one or more fixed resource budgets were exceeded"
            elif not report.slo_ok:
                report.status = RunStatus.INVARIANT_VIOLATION.value
                report.success = False
                report.reason = "foreground SLO guards were violated"
            elif not all(report.invariants.values()):
                report.status = RunStatus.INVARIANT_VIOLATION.value
                report.success = False
                report.reason = "final placement invariants failed: %s" % ",".join(
                    name for name, ok in report.invariants.items() if not ok
                )
            else:
                report.status = RunStatus.COMPLETED.value
                report.success = True
                report.reason = None
            self.log(
                "RECONCILIATION_FINISH",
                "reconciliation finished with status %s" % report.status,
                success=report.success,
                ticks_elapsed=report.ticks_elapsed,
            )
            return report
        except MetadataBudgetExceeded as exc:
            self.log("BUDGET_EXCEEDED", str(exc), error_type=type(exc).__name__)
            return self._build_failure_report(RunStatus.BUDGET_EXCEEDED, str(exc))
        except (InfeasiblePlacement, RedundancyViolation) as exc:
            self.log("SAFETY_BLOCK", str(exc), error_type=type(exc).__name__)
            return self._build_failure_report(RunStatus.INFEASIBLE, str(exc))
        except PlacementGenerationError as exc:
            self.log("RECONCILIATION_FAILED", str(exc), error_type=type(exc).__name__)
            return self._build_failure_report(RunStatus.INVARIANT_VIOLATION, str(exc))

    def _build_failure_report(self, status: RunStatus, reason: str) -> ReconciliationReport:
        report = self._build_report(complete=False)
        report.status = status.value
        report.success = False
        report.reason = reason
        return report

    # ------------------------------------------------------- conflict resolution
    def _resolve_content_conflicts(self) -> None:
        """Preserve divergent acknowledged contents as separate versions.

        Duplicate placements with the same digest are merged by the normal
        authority path.  A real content divergence for one version id cannot
        be silently overwritten; each digest becomes a distinct recovered
        object version under the current generation.
        """
        for version in list(self.versions.values()):
            groups: Dict[str, List[ReplicaCopy]] = defaultdict(list)
            for copy in version.copies:
                if copy.durable:
                    groups[copy.digest].append(copy)
            if len(groups) <= 1:
                if groups:
                    version.canonical_digest = next(iter(groups))
                continue

            version.conflict = True
            self.content_conflicts_preserved += 1
            self.conflict_originals.append(version)
            self.log(
                "CONTENT_CONFLICT_DETECTED",
                "version %s has %d distinct verified contents; preserving all"
                % (version.uid, len(groups)),
                uid=version.uid,
                digests=sorted(groups.keys()),
            )

            for digest, copies in groups.items():
                short = digest.replace("sha256:", "").replace("-", "")[-8:] or digest[:8]
                recovered_uid = "%s#%s@conflict-%s" % (version.key, version.version_id, short)
                if recovered_uid in self.versions:
                    continue
                recovered = ObjectVersion(
                    uid=recovered_uid,
                    key=version.key,
                    version_id="%s#conflict-%s" % (version.version_id, short),
                    digest=digest,
                    size_bytes=version.size_bytes,
                    acknowledged_write=version.acknowledged_write
                    or any(copy.acknowledged for copy in copies),
                    acknowledged_tick=version.acknowledged_tick,
                    canonical_digest=digest,
                )
                for copy in copies:
                    copy.uid = recovered_uid
                    recovered.copies.append(copy)
                self.versions[recovered_uid] = recovered
                self.log(
                    "CONFLICT_CONTENT_PRESERVED",
                    "recovered divergent content as %s" % recovered_uid,
                    uid=recovered_uid,
                    digest=digest,
                    copy_nodes=[copy.node_id for copy in copies],
                )

            version.copies = []
            version.conflict_resolved = True
            del self.versions[version.uid]

    # ------------------------------------------------------------- fence sweep
    def _begin_fence_sweep(self) -> None:
        current = self.current_generation()
        current_id = current.generation_id

        for job in self.jobs.values():
            if job.generation_id != current_id and job.status not in (
                JobStatus.COMPLETED,
                JobStatus.CANCELLED,
                JobStatus.FENCED,
            ):
                job.status = JobStatus.FENCED
                self.log(
                    "REPAIR_JOB_FENCED",
                    "repair job %s from generation %s is fenced by epoch %d"
                    % (job.job_id, job.generation_id, self.metadata.epoch),
                    job_id=job.job_id,
                    generation_id=job.generation_id,
                    current_generation_id=current_id,
                    fence_epoch=self.metadata.epoch,
                )

        for task in list(self.tasks.values()):
            if task.generation_id == current_id:
                continue

            if task.phase == TaskPhase.READY:
                # This is the exact stale commit race: an old worker wakes after
                # the new metadata publication and tries to commit its replica.
                try:
                    self.metadata.check_fence(task.generation_id, task.fence_epoch)
                except FenceViolation as exc:
                    task.phase = TaskPhase.REJECTED
                    task.error = str(exc)
                    self.fence_rejections += 1
                    self.log(
                        "STALE_REPLICA_COMMIT_REJECTED",
                        "old generation task %s cannot commit after new metadata publication"
                        % task.task_id,
                        task_id=task.task_id,
                        uid=task.uid,
                        generation_id=task.generation_id,
                        fence_epoch=task.fence_epoch,
                        current_epoch=self.metadata.epoch,
                        reason=exc.reason,
                    )
                continue

            if not task.phase.is_terminal():
                task.phase = TaskPhase.CANCELLED
                task.error = "superseded by current generation %s" % current_id
                if task.target_node is not None:
                    node = self.nodes.get(task.target_node)
                    if node is not None:
                        node.release(task.size_bytes)
                self.log(
                    "STALE_TASK_CANCELLED",
                    "queued/in-flight old-generation task %s was cancelled" % task.task_id,
                    task_id=task.task_id,
                    generation_id=task.generation_id,
                    target_node=task.target_node,
                )

    # ------------------------------------------------------------- planning
    def _plan_unified_repair(self) -> None:
        claims_by_uid: Dict[str, List[AuthorityClaim]] = defaultdict(list)
        for claim in self.claims:
            claims_by_uid[claim.uid].append(claim)
        self.claims_resolved = len(self.claims)
        self.merged_duplicate_versions = sum(
            1 for uid, claims in claims_by_uid.items()
            if len({claim.generation_id for claim in claims}) > 1
        )

        ordered_versions = sorted(
            self.versions.values(),
            key=lambda version: (-self._priority_for(version), version.uid),
        )
        for version in ordered_versions:
            canonical = version.canonical_digest or version.digest
            desired = self._resolve_desired_nodes(version)
            self.planned_placements[version.uid] = desired
            self._add_current_assignment(version, desired)

            if version.acknowledged_write and version.authority_generation_id is None:
                self.recovered_writes += 1
                self.log(
                    "ACKNOWLEDGED_WRITE_RECOVERY",
                    "acknowledged write %s is rescued into current placement %s"
                    % (version.uid, ",".join(desired)),
                    uid=version.uid,
                    digest=canonical,
                    source_nodes=[copy.node_id for copy in version.durable_copies(canonical)],
                    desired_nodes=desired,
                )

            existing_task_targets = {
                task.target_node
                for task in self.tasks.values()
                if task.uid == version.uid
                and task.generation_id == self.metadata.current_generation_id
                and task.is_transfer
                and not task.phase.is_terminal()
            }

            for target_node in desired:
                existing_copy = self._find_canonical_copy(version, target_node, canonical)
                if existing_copy is not None:
                    continue
                if target_node in existing_task_targets:
                    continue

                source_node = self._choose_source(version, canonical, target_node)
                kind = TaskKind.RESCUE_WRITE if version.acknowledged_write else TaskKind.PLANNED_MIGRATION
                task = MigrationTask(
                    task_id=self._new_task_id(),
                    uid=version.uid,
                    generation_id=self.metadata.current_generation_id or "",
                    fence_epoch=self.current_generation().fence_epoch,
                    kind=kind,
                    size_bytes=version.size_bytes,
                    source_node=source_node,
                    target_node=target_node,
                    phase=TaskPhase.QUEUED,
                    priority=self._priority_for(version),
                    created_tick=self.tick,
                )
                self.tasks[task.task_id] = task
                self.tasks_created_in_run += 1
                self.nodes[target_node].reserve(task.size_bytes)
                self.log(
                    "UNIFIED_REPAIR_TASK_PLANNED",
                    "planned %s copy %s -> %s for %s"
                    % (kind.value, source_node, target_node, version.uid),
                    task_id=task.task_id,
                    uid=version.uid,
                    source_node=source_node,
                    target_node=target_node,
                    size_bytes=task.size_bytes,
                )

            for copy in version.durable_copies(canonical):
                if copy.node_id not in desired:
                    self._ensure_retire_task(version, copy)

        released = self.metadata.compact_old_generations()
        if released:
            self.log("METADATA_COMPACTED", "released %d bytes of old generation indexes" % released)

    def _ensure_retire_task(self, version: ObjectVersion, copy: ReplicaCopy) -> None:
        for task in self.tasks.values():
            if task.kind == TaskKind.RETIRE_OLD and task.copy_id == copy.copy_id:
                return
        task = MigrationTask(
            task_id=self._new_task_id("DEL"),
            uid=version.uid,
            generation_id=self.metadata.current_generation_id or "",
            fence_epoch=self.current_generation().fence_epoch,
            kind=TaskKind.RETIRE_OLD,
            size_bytes=copy.size_bytes,
            source_node=copy.node_id,
            target_node=None,
            phase=TaskPhase.QUEUED,
            priority=-10,
            created_tick=self.tick,
            copy_id=copy.copy_id,
        )
        self.tasks[task.task_id] = task
        self.log(
            "RETIREMENT_PLANNED",
            "old copy %s on %s scheduled for add-before-delete retirement"
            % (copy.copy_id, copy.node_id),
            task_id=task.task_id,
            copy_id=copy.copy_id,
            node_id=copy.node_id,
        )

    # ------------------------------------------------------------- execution
    def _run_loop(self) -> bool:
        for tick in range(1, self.limits.window_ticks + 1):
            self.tick = tick
            self._run_tick()
            self._update_safety_metrics()
            if self._is_complete():
                return True
        return self._is_complete()

    def _run_tick(self) -> None:
        self._start_queued_transfers()
        running = [task for task in self.tasks.values() if task.phase == TaskPhase.COPYING]
        allowance = self.throttler.bandwidth_allowance(len(running))
        allocations = self._allocate_bandwidth(running, allowance)

        tick_bytes = 0
        for task in running:
            amount = allocations.get(task.task_id, 0)
            if amount <= 0:
                continue
            task.bytes_transferred += amount
            self.bytes_migrated += amount
            tick_bytes += amount
            if task.bytes_transferred >= task.size_bytes:
                task.bytes_transferred = task.size_bytes
                self._complete_transfer(task)

        self._finalize_objects()
        self._process_retirements()

        active_during_tick = len(running)
        metric = self.workload.tick(
            tick=self.tick,
            migration_bytes=tick_bytes,
            running_tasks=active_during_tick,
            bandwidth_allowance=allowance,
            throttle_factor=self.throttler.factor,
        )
        self.throttler.update(metric.recent_read_p99_ms)
        self.tick_metrics.append(metric)

    def _start_queued_transfers(self) -> None:
        queued = [
            task
            for task in self.tasks.values()
            if task.phase == TaskPhase.QUEUED and task.is_transfer
        ]
        queued.sort(key=lambda task: (-task.priority, task.created_tick, task.task_id))
        active_count = sum(
            1 for task in self.tasks.values() if task.phase == TaskPhase.COPYING
        )
        for task in queued:
            if active_count >= self.limits.max_active_tasks:
                break
            source_active = sum(
                1
                for candidate in self.tasks.values()
                if candidate.phase == TaskPhase.COPYING
                and candidate.source_node == task.source_node
            )
            if source_active >= self.limits.max_active_tasks_per_source:
                continue
            task.phase = TaskPhase.COPYING
            task.attempts += 1
            active_count += 1

    @staticmethod
    def _allocate_bandwidth(tasks: Sequence[MigrationTask], allowance: int) -> Dict[str, int]:
        active = [task for task in tasks if task.phase == TaskPhase.COPYING and task.remaining_bytes > 0]
        allocations: Dict[str, int] = {task.task_id: 0 for task in tasks}
        if allowance <= 0 or not active:
            return allocations

        ordered = sorted(active, key=lambda task: (-task.priority, task.created_tick, task.task_id))
        remaining_budget = int(allowance)
        fair_share = remaining_budget // len(ordered)

        for task in ordered:
            amount = min(task.remaining_bytes, fair_share)
            allocations[task.task_id] += amount
            remaining_budget -= amount

        for task in ordered:
            if remaining_budget <= 0:
                break
            already = allocations[task.task_id]
            need = task.remaining_bytes - already
            amount = min(need, remaining_budget)
            allocations[task.task_id] += amount
            remaining_budget -= amount

        return allocations

    def _complete_transfer(self, task: MigrationTask) -> None:
        version = self.versions.get(task.uid)
        if version is None:
            task.phase = TaskPhase.FAILED
            task.error = "object version disappeared during transfer"
            return

        digest = version.canonical_digest or version.digest
        copy = next((copy for copy in version.copies if copy.task_id == task.task_id), None)
        if copy is None:
            copy = ReplicaCopy(
                copy_id="%s:%s" % (task.task_id, task.target_node),
                uid=task.uid,
                node_id=task.target_node or "",
                digest=digest,
                size_bytes=task.size_bytes,
                generation_id=task.generation_id,
                status=ReplicaStatus.READY,
                verified=True,
                acknowledged=False,
                task_id=task.task_id,
                created_tick=self.tick,
            )
            task.copy_id = copy.copy_id
            version.copies.append(copy)
        else:
            copy.status = ReplicaStatus.READY
            copy.verified = True

        self.log(
            "REPLICA_TRANSFER_VERIFIED",
            "task %s verified %d bytes on %s" % (task.task_id, task.size_bytes, task.target_node),
            task_id=task.task_id,
            uid=task.uid,
            node_id=task.target_node,
            digest=digest,
        )

        try:
            self.metadata.check_fence(task.generation_id, task.fence_epoch)
        except FenceViolation as exc:
            task.phase = TaskPhase.REJECTED
            task.error = str(exc)
            self.fence_rejections += 1
            self.log(
                "CURRENT_TASK_FENCE_REJECTED",
                "transfer task %s lost its fence before commit" % task.task_id,
                task_id=task.task_id,
                reason=exc.reason,
            )
            return

        copy.status = ReplicaStatus.COMMITTED
        copy.committed_tick = self.tick
        task.phase = TaskPhase.DONE
        task.completed_tick = self.tick
        self.log(
            "REPLICA_COMMITTED",
            "current generation task %s committed replica on %s"
            % (task.task_id, task.target_node),
            task_id=task.task_id,
            uid=task.uid,
            node_id=task.target_node,
            generation_id=task.generation_id,
            fence_epoch=task.fence_epoch,
        )

    def _finalize_objects(self) -> None:
        current_id = self.metadata.current_generation_id
        for version in self.versions.values():
            if version.authority_generation_id == current_id:
                continue
            desired = self.planned_placements.get(version.uid)
            if not desired:
                continue

            ready_copies: List[ReplicaCopy] = []
            ready = True
            digest = version.canonical_digest or version.digest
            for node_id in desired:
                copy = self._find_canonical_copy(version, node_id, digest)
                if copy is None or not copy.durable:
                    ready = False
                    break
                ready_copies.append(copy)
            if ready:
                self._publish_authority(version, desired, ready_copies)

    def _publish_authority(
        self,
        version: ObjectVersion,
        desired: List[str],
        ready_copies: Sequence[ReplicaCopy],
    ) -> None:
        current = self.current_generation()
        self.metadata.check_fence(current.generation_id, current.fence_epoch)
        revision = version.authority_revision + 1
        record = AuthorityRecord(
            uid=version.uid,
            key=version.key,
            version_id=version.version_id,
            digest=version.canonical_digest or version.digest,
            generation_id=current.generation_id,
            target_nodes=list(desired),
            size_bytes=version.size_bytes,
            revision=revision,
            committed_tick=self.tick,
        )
        self.metadata.put_authority(record)
        version.authority_generation_id = current.generation_id
        version.authority_revision = revision
        for copy in ready_copies:
            if copy.status in (ReplicaStatus.READY, ReplicaStatus.STALE):
                copy.status = ReplicaStatus.COMMITTED
                copy.committed_tick = self.tick
        self.objects_authoritative += 1
        self.log(
            "OBJECT_AUTHORITY_PUBLISHED",
            "object version %s has exactly one authoritative placement generation %s"
            % (version.uid, current.generation_id),
            uid=version.uid,
            generation_id=current.generation_id,
            epoch=self.metadata.epoch,
            revision=revision,
            target_nodes=desired,
            digest=record.digest,
        )

    def _process_retirements(self) -> None:
        current_id = self.metadata.current_generation_id
        for task in list(self.tasks.values()):
            if task.kind != TaskKind.RETIRE_OLD or task.phase != TaskPhase.QUEUED:
                continue
            version = self.versions.get(task.uid)
            if version is None:
                task.phase = TaskPhase.FAILED
                task.error = "object version missing during retirement"
                continue
            if version.authority_generation_id != current_id:
                continue

            copy = next((item for item in version.copies if item.copy_id == task.copy_id), None)
            if copy is None:
                task.phase = TaskPhase.FAILED
                task.error = "retirement copy %s not found" % task.copy_id
                continue

            desired = self.planned_placements.get(version.uid, [])
            if copy.node_id in desired:
                task.phase = TaskPhase.CANCELLED
                task.error = "copy is part of current authoritative placement"
                continue

            digest = version.canonical_digest or version.digest
            safe, reason = deletion_is_safe(
                copy, version.copies, self.nodes, self.limits, digest
            )
            if not safe:
                self.log(
                    "RETIREMENT_BLOCKED_BY_REDUNDANCY",
                    "retirement of %s on %s deferred: %s" % (copy.copy_id, copy.node_id, reason),
                    task_id=task.task_id,
                    copy_id=copy.copy_id,
                )
                continue

            copy.status = ReplicaStatus.DELETED
            node = self.nodes.get(copy.node_id)
            if node is not None:
                node.release(copy.size_bytes)
            task.phase = TaskPhase.DONE
            task.completed_tick = self.tick
            self.copies_retired += 1
            self.log(
                "OLD_GENERATION_COPY_RETIRED",
                "deleted obsolete copy %s on %s after current authority was complete"
                % (copy.copy_id, copy.node_id),
                task_id=task.task_id,
                uid=version.uid,
                node_id=copy.node_id,
                generation_id=copy.generation_id,
            )

    # ------------------------------------------------------------- invariants
    def _update_safety_metrics(self) -> None:
        for version in self.versions.values():
            digest = version.canonical_digest or version.digest
            replica_count, domain_count, _ = redundancy_state(
                version.copies, self.nodes, self.limits, digest
            )
            self.min_durable_replicas = min(self.min_durable_replicas, replica_count)
            self.min_live_failure_domains = min(self.min_live_failure_domains, domain_count)
            if replica_count < self.limits.replica_factor or domain_count < self.limits.min_failure_domains:
                self.redundancy_violations += 1

    def _is_complete(self) -> bool:
        if any(not task.phase.is_terminal() for task in self.tasks.values()):
            return False
        current_id = self.metadata.current_generation_id
        return all(version.authority_generation_id == current_id for version in self.versions.values())

    # ------------------------------------------------------------- reporting
    def _build_report(self, complete: bool) -> ReconciliationReport:
        phase_counts = Counter(task.phase for task in self.tasks.values())
        metrics = list(self.tick_metrics)
        bandwidth_peak = max((metric.migration_bytes for metric in metrics), default=0)
        peak_active = max((metric.running_tasks for metric in metrics), default=0)
        slo = self.workload.slo_snapshot()

        bandwidth_ok = all(
            metric.migration_bytes <= self.limits.bandwidth_bytes_per_tick for metric in metrics
        )
        active_ok = peak_active <= self.limits.max_active_tasks
        metadata_ok = self.metadata.memory_peak_bytes <= self.limits.metadata_memory_bytes
        window_ok = self.tick <= self.limits.window_ticks

        current_id = self.metadata.current_generation_id
        authority_unique = all(
            version.authority_generation_id == current_id for version in self.versions.values()
        )
        authority_records_match = len(self.metadata.authority) == len(self.versions)
        acknowledged_preserved = self._all_acknowledged_data_preserved()
        redundancy_ok = (
            self.redundancy_violations == 0
            and self.min_live_failure_domains >= self.limits.min_failure_domains
            and self.min_durable_replicas >= self.limits.replica_factor
        )
        stale_commit_guard_ok = self.fence_rejections >= 1 or not self._has_stale_ready_commit_race()
        no_terminal_stale_commit = self._no_old_generation_authority_after_publish()

        throughput_ok = slo["throughput_ratio"] >= self.limits.throughput_floor_ratio - 1e-9
        p99_ratio = slo["read_p99_ratio"]
        p99_ok = p99_ratio <= self.limits.read_p99_max_ratio + 1e-9
        slo_ok = throughput_ok and p99_ok

        unresolved = []
        for task in self.tasks.values():
            if not task.phase.is_terminal():
                unresolved.append("task:%s:%s" % (task.task_id, task.phase.value))
        for version in self.versions.values():
            if version.authority_generation_id != current_id:
                unresolved.append("version:%s" % version.uid)

        report = ReconciliationReport(
            success=False,
            status=RunStatus.COMPLETED.value if complete else RunStatus.WINDOW_EXCEEDED.value,
            ticks_elapsed=self.tick,
            window_ticks=self.limits.window_ticks,
            current_generation_id=current_id,
            metadata_epoch=self.metadata.epoch,
            objects_total=self.initial_object_count,
            objects_authoritative=self.objects_authoritative,
            acknowledged_writes=sum(1 for version in self.versions.values() if version.acknowledged_write)
            + len(self.conflict_originals),
            recovered_writes=self.recovered_writes,
            merged_duplicate_versions=self.merged_duplicate_versions,
            content_conflicts_preserved=self.content_conflicts_preserved,
            authority_claims_resolved=self.claims_resolved,
            tasks_total=len(self.tasks),
            tasks_completed=phase_counts.get(TaskPhase.DONE, 0),
            tasks_rejected=phase_counts.get(TaskPhase.REJECTED, 0),
            tasks_cancelled=phase_counts.get(TaskPhase.CANCELLED, 0),
            tasks_failed=phase_counts.get(TaskPhase.FAILED, 0),
            tasks_queued=phase_counts.get(TaskPhase.QUEUED, 0),
            tasks_copying=phase_counts.get(TaskPhase.COPYING, 0),
            bytes_migrated=self.bytes_migrated,
            copies_retired=self.copies_retired,
            fence_rejections=self.fence_rejections,
            redundancy_violations=self.redundancy_violations,
            min_durable_replicas=self.min_durable_replicas,
            min_live_failure_domains=self.min_live_failure_domains,
            required_replicas=self.limits.replica_factor,
            required_failure_domains=self.limits.min_failure_domains,
            bandwidth_peak_bytes_per_tick=bandwidth_peak,
            bandwidth_limit_bytes_per_tick=self.limits.bandwidth_bytes_per_tick,
            peak_active_tasks=peak_active,
            max_active_tasks=self.limits.max_active_tasks,
            metadata_memory_peak_bytes=self.metadata.memory_peak_bytes,
            metadata_memory_limit_bytes=self.limits.metadata_memory_bytes,
            budget_ok={
                "bandwidth": bandwidth_ok,
                "active_tasks": active_ok,
                "metadata_memory": metadata_ok,
                "window": window_ok,
                "all": bandwidth_ok and active_ok and metadata_ok and window_ok,
            },
            slo=slo,
            slo_ok=slo_ok,
            invariants={
                "one_authoritative_generation_per_version": authority_unique,
                "authority_records_complete": authority_records_match,
                "acknowledged_writes_preserved": acknowledged_preserved,
                "failure_domain_redundancy_floor": redundancy_ok,
                "stale_generation_commit_fenced": stale_commit_guard_ok,
                "old_generation_not_authoritative": no_terminal_stale_commit,
            },
            unresolved=unresolved,
            final_authority=[
                record.to_dict()
                for record in sorted(self.metadata.authority.values(), key=lambda item: item.uid)
            ],
            tick_metrics=[metric.to_dict() for metric in metrics],
            audit_events=[event.to_dict() for event in self.audit],
        )
        report.slo["throughput_floor_ratio"] = self.limits.throughput_floor_ratio
        report.slo["read_p99_max_ratio"] = self.limits.read_p99_max_ratio
        return report

    def _all_acknowledged_data_preserved(self) -> bool:
        for version in self.versions.values():
            if not version.acknowledged_write:
                continue
            digest = version.canonical_digest or version.digest
            durable = version.durable_copies(digest)
            _, domain_count, _ = redundancy_state(
                durable, self.nodes, self.limits, digest
            )
            if len(durable) < self.limits.replica_factor:
                return False
            if domain_count < self.limits.min_failure_domains:
                return False
        for original in self.conflict_originals:
            if original.acknowledged_write and self.content_conflicts_preserved <= 0:
                return False
        return True

    def _has_stale_ready_commit_race(self) -> bool:
        current_id = self.metadata.current_generation_id
        return any(
            task.generation_id != current_id and task.phase == TaskPhase.READY
            for task in self.tasks.values()
        )

    def _no_old_generation_authority_after_publish(self) -> bool:
        current_id = self.metadata.current_generation_id
        for record in self.metadata.authority.values():
            if record.generation_id != current_id:
                return False
        for version in self.versions.values():
            if version.authority_generation_id is not None and version.authority_generation_id != current_id:
                return False
        return True
