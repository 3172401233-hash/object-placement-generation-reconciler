"""Deterministic narrative scenario for the overlapping-generation incident.

The scenario is an in-memory simulation of the exact failure sequence in the
task statement:

* a node loses heartbeat and the first repair generation moves replicas;
* the node rejoins and a second failure-domain rebalance generates another
  placement;
* the second generation publishes metadata while old migration tasks are active;
* a confirmed client write is routed to the abandoned old replica set;
* one object version has competing authority claims from both generations.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from .metadata import MetadataStore
from .models import (
    AuthorityClaim,
    MEBIBYTE,
    MigrationTask,
    Node,
    NodeStatus,
    ObjectVersion,
    PlacementAssignment,
    PlacementGeneration,
    ReplicaCopy,
    ReplicaStatus,
    JobStatus,
    RepairJob,
    ResourceLimits,
    TaskKind,
    TaskPhase,
)
from .reconciler import ReconciliationOrchestrator, ReconciliationReport


@dataclass
class NarrativeScenario:
    name: str
    description: str
    limits: ResourceLimits
    nodes: List[Node]
    versions: List[ObjectVersion]
    generations: List[PlacementGeneration]
    jobs: List[RepairJob]
    tasks: List[MigrationTask]
    claims: List[AuthorityClaim]
    metadata: MetadataStore
    timeline: List[Dict[str, Any]] = field(default_factory=list)
    expected: Dict[str, Any] = field(default_factory=dict)

    def orchestrator(self, seed: Optional[int] = None) -> ReconciliationOrchestrator:
        return ReconciliationOrchestrator(
            limits=self.limits,
            nodes=self.nodes,
            versions=self.versions,
            generations=self.generations,
            jobs=self.jobs,
            tasks=self.tasks,
            claims=self.claims,
            metadata=self.metadata,
            seed=seed,
        )

    def run(self, seed: Optional[int] = None) -> ReconciliationReport:
        return self.orchestrator(seed=seed).run()


def _standard_limits() -> ResourceLimits:
    return ResourceLimits(
        maintenance_window_seconds=90,
        tick_seconds=1,
        migration_bandwidth_limit_bps=12 * MEBIBYTE,
        max_active_tasks=8,
        max_active_tasks_per_source=2,
        metadata_memory_bytes=16 * MEBIBYTE,
        replica_factor=3,
        min_failure_domains=3,
        failure_domain_level="rack",
        capacity_watermark=0.90,
        throughput_floor_ratio=0.80,
        read_p99_max_ratio=1.15,
        seed=76337,
    )


def _build_nodes() -> List[Node]:
    capacity = 1 << 40
    return [
        Node("n1", "h1", "r1", "z1", capacity),
        Node("n2", "h2", "r1", "z1", capacity),
        Node("n3", "h3", "r2", "z2", capacity, status=NodeStatus.ONLINE),
        Node("n4", "h4", "r2", "z2", capacity),
        Node("n5", "h5", "r3", "z3", capacity),
        Node("n6", "h6", "r3", "z3", capacity),
    ]


def _add_copy(
    version: ObjectVersion,
    node: Node,
    digest: str,
    size_bytes: int,
    generation_id: str,
    status: ReplicaStatus = ReplicaStatus.READY,
    acknowledged: bool = False,
    tick: int = 0,
    task_id: Optional[str] = None,
    copy_id: Optional[str] = None,
) -> ReplicaCopy:
    actual_copy_id = copy_id or "copy-%s-%s-%s" % (version.uid, node.node_id, generation_id)
    copy = ReplicaCopy(
        copy_id=actual_copy_id,
        uid=version.uid,
        node_id=node.node_id,
        digest=digest,
        size_bytes=size_bytes,
        generation_id=generation_id,
        status=status,
        verified=True,
        acknowledged=acknowledged,
        task_id=task_id,
        created_tick=tick,
        committed_tick=tick if status == ReplicaStatus.COMMITTED else None,
    )
    version.copies.append(copy)
    node.reserve(size_bytes)
    return copy


def _make_version(uid: str, key: str, version_id: str, digest: str, size: int,
                  acknowledged: bool = False, tick: Optional[int] = None) -> ObjectVersion:
    return ObjectVersion(
        uid=uid,
        key=key,
        version_id=version_id,
        digest=digest,
        size_bytes=size,
        acknowledged_write=acknowledged,
        acknowledged_tick=tick,
        canonical_digest=digest,
    )


def _assignment(version: ObjectVersion, nodes: List[str], generation_id: str, priority: int = 0) -> PlacementAssignment:
    return PlacementAssignment(
        uid=version.uid,
        key=version.key,
        version_id=version.version_id,
        digest=version.digest,
        size_bytes=version.size_bytes,
        target_nodes=list(nodes),
        generation_id=generation_id,
        priority=priority,
    )


def build_narrative_scenario(limits: Optional[ResourceLimits] = None) -> NarrativeScenario:
    """Build the default overlapping-generation incident."""
    cfg = limits or _standard_limits()
    nodes = _build_nodes()
    nodes_by_id = {node.node_id: node for node in nodes}
    metadata = MetadataStore(cfg)

    photo = _make_version(
        "bucket/photo.jpg#v1", "bucket/photo.jpg", "v1", "sha256:photo-v1", 6 * MEBIBYTE
    )
    report = _make_version(
        "bucket/report.pdf#v2", "bucket/report.pdf", "v2", "sha256:report-v2-write",
        4 * MEBIBYTE, acknowledged=True, tick=14,
    )
    data = _make_version(
        "bucket/data.bin#v1", "bucket/data.bin", "v1", "sha256:data-v1", 8 * MEBIBYTE
    )
    media = _make_version(
        "bucket/media.mov#v1", "bucket/media.mov", "v1", "sha256:media-v1", 10 * MEBIBYTE
    )
    logs = _make_version(
        "bucket/logs.log#v1", "bucket/logs.log", "v1", "sha256:logs-v1", 3 * MEBIBYTE
    )
    versions = [photo, report, data, media, logs]

    # ---- G0: baseline placement, one replica in each rack -----------------
    g0 = PlacementGeneration(
        generation_id="G0",
        plan_id="PLAN-G0-BASELINE",
        job_id="JOB-BASE",
        created_tick=0,
        reason="initial three-rack placement",
        placement_groups={
            "bucket/photo.jpg": ["n1", "n3", "n5"],
            "bucket/report.pdf": ["n1", "n3", "n5"],
            "bucket/data.bin": ["n1", "n3", "n5"],
            "bucket/media.mov": ["n2", "n4", "n6"],
            "bucket/logs.log": ["n1", "n3", "n5"],
        },
    )
    g0.assignments[photo.uid] = _assignment(photo, ["n1", "n3", "n5"], "G0")
    g0.assignments[data.uid] = _assignment(data, ["n1", "n3", "n5"], "G0")
    g0.assignments[media.uid] = _assignment(media, ["n2", "n4", "n6"], "G0")
    g0.assignments[logs.uid] = _assignment(logs, ["n1", "n3", "n5"], "G0")
    metadata.publish_generation(g0, tick=0)

    for uid, node_id in [
        (photo.uid, "n1"), (photo.uid, "n3"), (photo.uid, "n5"),
        (data.uid, "n1"), (data.uid, "n3"), (data.uid, "n5"),
        (media.uid, "n2"), (media.uid, "n4"), (media.uid, "n6"),
        (logs.uid, "n1"), (logs.uid, "n3"), (logs.uid, "n5"),
    ]:
        version = next(item for item in versions if item.uid == uid)
        digest = version.digest
        _add_copy(version, nodes_by_id[node_id], digest, version.size_bytes, "G0",
                  status=ReplicaStatus.COMMITTED, tick=0)

    # ---- G1: failure repair after n3 heartbeat loss -----------------------
    g1 = PlacementGeneration(
        generation_id="G1",
        plan_id="PLAN-R1-FAILURE-REPAIR",
        job_id="JOB-R1",
        created_tick=1,
        reason="n3 unreachable; replace lost rack-2 replica and continue repair",
        parent_generation_id="G0",
        placement_groups={
            "bucket/photo.jpg": ["n1", "n4", "n5"],
            "bucket/report.pdf": ["n1", "n4", "n5"],
            "bucket/data.bin": ["n1", "n4", "n5"],
            "bucket/media.mov": ["n1", "n4", "n6"],
            "bucket/logs.log": ["n1", "n4", "n5"],
        },
    )
    g1.assignments[photo.uid] = _assignment(photo, ["n1", "n4", "n5"], "G1", priority=100)
    g1.assignments[data.uid] = _assignment(data, ["n1", "n4", "n5"], "G1", priority=100)
    g1.assignments[media.uid] = _assignment(media, ["n1", "n4", "n6"], "G1")
    g1.assignments[logs.uid] = _assignment(logs, ["n1", "n4", "n5"], "G1", priority=100)
    metadata.publish_generation(g1, tick=2)
    job_r1 = RepairJob(
        job_id="JOB-R1", generation_id="G1", created_tick=1,
        kind="NODE_FAILURE_REPAIR", status=JobStatus.ACTIVE, fence_epoch=g1.fence_epoch,
    )

    tasks: List[MigrationTask] = []

    # Old photo migration is still copying when G2 is published.
    old_photo_task = MigrationTask(
        task_id="T-R1-PHOTO-N4", uid=photo.uid, generation_id="G1",
        fence_epoch=g1.fence_epoch, kind=TaskKind.REPAIR_REDUNDANCY,
        size_bytes=photo.size_bytes, source_node="n1", target_node="n4",
        phase=TaskPhase.COPYING, priority=100, bytes_transferred=2 * MEBIBYTE,
        created_tick=3, attempts=1,
    )
    tasks.append(old_photo_task)
    nodes_by_id["n4"].reserve(photo.size_bytes)

    # Old logs migration is also in flight.
    old_logs_task = MigrationTask(
        task_id="T-R1-LOGS-N4", uid=logs.uid, generation_id="G1",
        fence_epoch=g1.fence_epoch, kind=TaskKind.REPAIR_REDUNDANCY,
        size_bytes=logs.size_bytes, source_node="n1", target_node="n4",
        phase=TaskPhase.COPYING, priority=100, bytes_transferred=1 * MEBIBYTE,
        created_tick=4, attempts=1,
    )
    tasks.append(old_logs_task)
    nodes_by_id["n4"].reserve(logs.size_bytes)

    # Old media rebalance task is in flight to n1.
    old_media_task = MigrationTask(
        task_id="T-R1-MEDIA-N1", uid=media.uid, generation_id="G1",
        fence_epoch=g1.fence_epoch, kind=TaskKind.PLANNED_MIGRATION,
        size_bytes=media.size_bytes, source_node="n2", target_node="n1",
        phase=TaskPhase.COPYING, priority=10, bytes_transferred=4 * MEBIBYTE,
        created_tick=5, attempts=1,
    )
    tasks.append(old_media_task)
    nodes_by_id["n1"].reserve(media.size_bytes)

    # Old data migration finished data transfer but its commit is pending when
    # the new generation is published.  This is the stale-commit race.
    old_data_task = MigrationTask(
        task_id="T-R1-DATA-N4-COMMIT", uid=data.uid, generation_id="G1",
        fence_epoch=g1.fence_epoch, kind=TaskKind.MERGE_DUPLICATE,
        size_bytes=data.size_bytes, source_node="n1", target_node="n4",
        phase=TaskPhase.READY, priority=100, bytes_transferred=data.size_bytes,
        created_tick=6, completed_tick=11,
    )
    tasks.append(old_data_task)
    _add_copy(
        data, nodes_by_id["n4"], data.digest, data.size_bytes, "G1",
        status=ReplicaStatus.READY, tick=11, task_id=old_data_task.task_id,
        copy_id="copy-%s-n4-G1" % data.uid,
    )
    old_data_task.copy_id = "copy-%s-n4-G1" % data.uid

    # ---- Member recovery and G2 failure-domain rebalance ----------------
    g2 = PlacementGeneration(
        generation_id="G2",
        plan_id="PLAN-R2-MEMBER-REBALANCE",
        job_id="JOB-R2",
        created_tick=9,
        reason="n3 recovered; rebalance each rack to the alternate member",
        parent_generation_id="G1",
        placement_groups={
            "bucket/photo.jpg": ["n2", "n4", "n6"],
            "bucket/report.pdf": ["n2", "n4", "n6"],
            "bucket/data.bin": ["n2", "n4", "n6"],
            "bucket/media.mov": ["n2", "n4", "n5"],
            "bucket/logs.log": ["n2", "n4", "n6"],
        },
    )
    g2.assignments[photo.uid] = _assignment(photo, ["n2", "n4", "n6"], "G2", priority=20)
    g2.assignments[data.uid] = _assignment(data, ["n2", "n4", "n6"], "G2", priority=20)
    g2.assignments[media.uid] = _assignment(media, ["n2", "n4", "n5"], "G2", priority=20)
    g2.assignments[logs.uid] = _assignment(logs, ["n2", "n4", "n6"], "G2", priority=20)
    metadata.publish_generation(g2, tick=12)
    job_r2 = RepairJob(
        job_id="JOB-R2", generation_id="G2", created_tick=9,
        kind="MEMBER_RECOVERY_REBALANCE", status=JobStatus.ACTIVE, fence_epoch=g2.fence_epoch,
    )

    # G2 completed copies for the duplicate data object.
    data_n2_task = MigrationTask(
        task_id="T-R2-DATA-N2", uid=data.uid, generation_id="G2",
        fence_epoch=g2.fence_epoch, kind=TaskKind.PLANNED_MIGRATION,
        size_bytes=data.size_bytes, source_node="n1", target_node="n2",
        phase=TaskPhase.DONE, priority=20, bytes_transferred=data.size_bytes,
        created_tick=9, completed_tick=13,
    )
    tasks.append(data_n2_task)
    _add_copy(
        data, nodes_by_id["n2"], data.digest, data.size_bytes, "G2",
        status=ReplicaStatus.COMMITTED, tick=13, task_id=data_n2_task.task_id,
        copy_id="copy-%s-n2-G2" % data.uid,
    )
    data_n2_task.copy_id = "copy-%s-n2-G2" % data.uid

    data_n6_task = MigrationTask(
        task_id="T-R2-DATA-N6", uid=data.uid, generation_id="G2",
        fence_epoch=g2.fence_epoch, kind=TaskKind.PLANNED_MIGRATION,
        size_bytes=data.size_bytes, source_node="n5", target_node="n6",
        phase=TaskPhase.DONE, priority=20, bytes_transferred=data.size_bytes,
        created_tick=9, completed_tick=13,
    )
    tasks.append(data_n6_task)
    _add_copy(
        data, nodes_by_id["n6"], data.digest, data.size_bytes, "G2",
        status=ReplicaStatus.COMMITTED, tick=13, task_id=data_n6_task.task_id,
        copy_id="copy-%s-n6-G2" % data.uid,
    )
    data_n6_task.copy_id = "copy-%s-n6-G2" % data.uid

    # G2 queued migrations for photo.
    for task_id, uid, version_obj, source, target in [
        ("T-R2-PHOTO-N2", photo.uid, photo, "n1", "n2"),
        ("T-R2-PHOTO-N6", photo.uid, photo, "n5", "n6"),
        ("T-R2-LOGS-N2", logs.uid, logs, "n1", "n2"),
        ("T-R2-LOGS-N6", logs.uid, logs, "n5", "n6"),
        ("T-R2-MEDIA-N5", media.uid, media, "n6", "n5"),
    ]:
        task = MigrationTask(
            task_id=task_id, uid=uid, generation_id="G2", fence_epoch=g2.fence_epoch,
            kind=TaskKind.PLANNED_MIGRATION, size_bytes=version_obj.size_bytes,
            source_node=source, target_node=target, phase=TaskPhase.QUEUED,
            priority=20, created_tick=10,
        )
        tasks.append(task)
        nodes_by_id[target].reserve(version_obj.size_bytes)

    # ---- Confirmed stale write after G2 metadata switch ------------------
    # A client/proxy still holding G1 metadata acknowledged three replicas in
    # the abandoned G1 group.  The write is durable but absent from G2 plans.
    for node_id in ("n1", "n4", "n5"):
        _add_copy(
            report, nodes_by_id[node_id], report.digest, report.size_bytes, "G1",
            status=ReplicaStatus.READY, acknowledged=True, tick=14,
            copy_id="copy-%s-%s-G1-write" % (report.uid, node_id),
        )

    claims = [
        AuthorityClaim(
            claim_id="CLAIM-DATA-G1", uid=data.uid, generation_id="G1",
            fence_epoch=g1.fence_epoch, node_ids=["n1", "n4", "n5"],
            claimed_tick=11, digest=data.digest,
        ),
        AuthorityClaim(
            claim_id="CLAIM-DATA-G2", uid=data.uid, generation_id="G2",
            fence_epoch=g2.fence_epoch, node_ids=["n2", "n4", "n6"],
            claimed_tick=12, digest=data.digest,
        ),
        AuthorityClaim(
            claim_id="CLAIM-REPORT-G1-STALE-WRITE", uid=report.uid, generation_id="G1",
            fence_epoch=g1.fence_epoch, node_ids=["n1", "n4", "n5"],
            claimed_tick=14, digest=report.digest,
        ),
    ]

    timeline = [
        {"tick": 0, "event": "baseline", "detail": "G0 places three replicas across racks r1/r2/r3"},
        {"tick": 1, "event": "node_lost", "detail": "n3 heartbeat lost; R1 failure repair starts"},
        {"tick": 2, "event": "generation_published", "detail": "G1 metadata epoch %d is published" % g1.fence_epoch},
        {"tick": 5, "event": "migration_in_progress", "detail": "R1 copies photo/logs/media toward replacement nodes"},
        {"tick": 8, "event": "member_recovered", "detail": "n3 rejoins with its original replica intact"},
        {"tick": 9, "event": "second_plan_created", "detail": "R2 creates G2 rack rebalance plan"},
        {"tick": 12, "event": "metadata_switched", "detail": "G2 metadata epoch %d becomes current" % g2.fence_epoch},
        {"tick": 13, "event": "stale_commit_race", "detail": "R1 wakes and attempts to commit the G1 data replica"},
        {"tick": 14, "event": "stale_client_write", "detail": "confirmed report v2 is written only to G1 nodes n1/n4/n5"},
        {"tick": 14, "event": "dual_authority", "detail": "data v1 has competing G1 and G2 authority claims"},
        {"tick": 15, "event": "reconciliation_start", "detail": "single generation-fenced reconciler takes over"},
    ]

    expected = {
        "current_generation_id": "G2",
        "objects_authoritative": 5,
        "recovered_writes": 1,
        "merged_duplicate_versions": 1,
        "fence_rejections_min": 1,
        "max_ticks": cfg.window_ticks,
        "min_final_domains": 3,
        "throughput_floor_ratio": cfg.throughput_floor_ratio,
        "read_p99_max_ratio": cfg.read_p99_max_ratio,
    }

    return NarrativeScenario(
        name="object-placement-generation-overlap",
        description="Concurrent node-loss repair, member recovery and rack rebalance",
        limits=cfg,
        nodes=nodes,
        versions=versions,
        generations=[g0, g1, g2],
        jobs=[job_r1, job_r2],
        tasks=tasks,
        claims=claims,
        metadata=metadata,
        timeline=timeline,
        expected=expected,
    )


def run_default_acceptance() -> ReconciliationReport:
    return build_narrative_scenario().run()
