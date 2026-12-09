import unittest

from placement_generation.metadata import MetadataStore
from placement_generation.models import (
    Node,
    ObjectVersion,
    PlacementGeneration,
    ReplicaCopy,
    ReplicaStatus,
    ResourceLimits,
)
from placement_generation.reconciler import ReconciliationOrchestrator


def nodes():
    return [
        Node("n1", "h1", "r1", "z1", 1 << 30),
        Node("n2", "h2", "r1", "z1", 1 << 30),
        Node("n3", "h3", "r2", "z2", 1 << 30),
        Node("n4", "h4", "r2", "z2", 1 << 30),
        Node("n5", "h5", "r3", "z3", 1 << 30),
        Node("n6", "h6", "r3", "z3", 1 << 30),
    ]


class ContentConflictTests(unittest.TestCase):
    def test_divergent_acknowledged_contents_are_preserved_as_distinct_versions(self):
        limits = ResourceLimits(maintenance_window_seconds=20, seed=11)
        metadata = MetadataStore(limits)
        generation = PlacementGeneration(
            generation_id="G1",
            plan_id="P1",
            job_id="J1",
            created_tick=0,
            reason="conflict recovery",
            placement_groups={"bucket/conflict": ["n1", "n4", "n6"]},
        )
        metadata.publish_generation(generation, tick=0)

        original = ObjectVersion(
            uid="bucket/conflict#v1",
            key="bucket/conflict",
            version_id="v1",
            digest="digest-a",
            size_bytes=1024,
            acknowledged_write=True,
            acknowledged_tick=10,
        )
        original.copies.extend([
            ReplicaCopy("a-n1", original.uid, "n1", "digest-a", 1024, "G1", ReplicaStatus.COMMITTED),
            ReplicaCopy("a-n3", original.uid, "n3", "digest-a", 1024, "G1", ReplicaStatus.COMMITTED),
            ReplicaCopy("a-n5", original.uid, "n5", "digest-a", 1024, "G1", ReplicaStatus.COMMITTED),
            ReplicaCopy("b-n2", original.uid, "n2", "digest-b", 1024, "G1", ReplicaStatus.READY, acknowledged=True),
            ReplicaCopy("b-n4", original.uid, "n4", "digest-b", 1024, "G1", ReplicaStatus.READY, acknowledged=True),
            ReplicaCopy("b-n6", original.uid, "n6", "digest-b", 1024, "G1", ReplicaStatus.READY, acknowledged=True),
        ])
        for copy in original.copies:
            next(node for node in nodes() if node.node_id == copy.node_id).reserve(copy.size_bytes)

        orchestrator = ReconciliationOrchestrator(
            limits=limits,
            nodes=nodes(),
            versions=[original],
            generations=[generation],
            metadata=metadata,
        )
        report = orchestrator.run()

        self.assertTrue(report.success, report.reason)
        self.assertEqual(report.content_conflicts_preserved, 1)
        self.assertEqual(len(report.final_authority), 2)
        digests = {record["digest"] for record in report.final_authority}
        self.assertEqual(digests, {"digest-a", "digest-b"})
        for record in report.final_authority:
            self.assertEqual(record["generation_id"], "G1")
            self.assertEqual(record["target_nodes"], ["n1", "n4", "n6"])
            self.assertTrue(all(invariant for invariant in report.invariants.values()))


if __name__ == "__main__":
    unittest.main()
