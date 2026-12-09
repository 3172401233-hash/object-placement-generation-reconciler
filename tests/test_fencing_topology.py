import unittest
from dataclasses import replace

from placement_generation.errors import (
    FenceViolation,
    InfeasiblePlacement,
    MetadataBudgetExceeded,
    MetadataCASConflict,
)
from placement_generation.metadata import MetadataStore
from placement_generation.models import (
    AuthorityRecord,
    Node,
    PlacementAssignment,
    PlacementGeneration,
    ReplicaCopy,
    ReplicaStatus,
    ResourceLimits,
)
from placement_generation.topology import deletion_is_safe, select_placement, validate_target_set


def six_nodes():
    return [
        Node("n1", "h1", "r1", "z1", 1 << 30),
        Node("n2", "h2", "r1", "z1", 1 << 30),
        Node("n3", "h3", "r2", "z2", 1 << 30),
        Node("n4", "h4", "r2", "z2", 1 << 30),
        Node("n5", "h5", "r3", "z3", 1 << 30),
        Node("n6", "h6", "r3", "z3", 1 << 30),
    ]


class FenceAndMetadataTests(unittest.TestCase):
    def test_publish_epoch_fences_old_generation(self):
        store = MetadataStore(ResourceLimits(metadata_memory_bytes=1 << 20))
        g0 = PlacementGeneration("G0", "P0", "J0", 0, "base")
        g1 = PlacementGeneration("G1", "P1", "J1", 1, "new")

        epoch0 = store.publish_generation(g0, tick=0)
        epoch1 = store.publish_generation(g1, tick=1)
        self.assertEqual((epoch0, epoch1), (1, 2))
        store.check_fence("G1", 2)

        with self.assertRaises(FenceViolation):
            store.check_fence("G0", 1)
        with self.assertRaises(FenceViolation):
            store.check_fence("G1", 1)
        with self.assertRaises(FenceViolation):
            store.check_fence("G-unknown", 99)

    def test_authority_record_uses_revision_cas(self):
        store = MetadataStore(ResourceLimits(metadata_memory_bytes=1 << 20))
        record = AuthorityRecord(
            uid="k#v1", key="k", version_id="v1", digest="d",
            generation_id="G1", target_nodes=["n1", "n2", "n3"],
            size_bytes=10, revision=1, committed_tick=1,
        )
        store.put_authority(record)

        with self.assertRaises(MetadataCASConflict):
            store.put_authority(replace(record))

        newer = replace(record, revision=2, target_nodes=["n1", "n4", "n5"])
        store.put_authority(newer, expected_revision=1)
        self.assertEqual(store.get_authority("k#v1").revision, 2)

        with self.assertRaises(MetadataCASConflict):
            store.put_authority(replace(newer, revision=2), expected_revision=2)

    def test_metadata_memory_cap_is_hard(self):
        store = MetadataStore(ResourceLimits(metadata_memory_bytes=180))
        assignment = PlacementAssignment(
            uid="k#v1", key="k", version_id="v1", digest="sha256:abcdef",
            size_bytes=1024, target_nodes=["n1", "n2", "n3"], generation_id="G1",
        )
        generation = PlacementGeneration(
            generation_id="G-large", plan_id="PLAN-large", job_id="JOB-large",
            created_tick=0, reason="metadata budget test", assignments={"k#v1": assignment},
        )
        with self.assertRaises(MetadataBudgetExceeded):
            store.publish_generation(generation, tick=0)
        self.assertEqual(store.epoch, 0)
        self.assertIsNone(store.current_generation_id)


class TopologyTests(unittest.TestCase):
    def test_selects_distinct_rack_domains_and_prefers_existing(self):
        nodes = six_nodes()
        limits = ResourceLimits()
        selected = select_placement(nodes, 1024, limits, preferred_node_ids=["n4"])
        self.assertEqual(selected[0], "n4")
        by_id = {node.node_id: node for node in nodes}
        domains = [by_id[node_id].rack_id for node_id in selected]
        self.assertEqual(len(set(domains)), 3)

    def test_rejects_two_replicas_in_same_failure_domain(self):
        nodes = six_nodes()
        by_id = {node.node_id: node for node in nodes}
        with self.assertRaises(InfeasiblePlacement):
            validate_target_set(by_id, ["n1", "n2", "n3"], ResourceLimits())

    def test_rejects_offline_and_unknown_targets(self):
        nodes = six_nodes()
        nodes[2].status = nodes[2].status.__class__.OFFLINE
        by_id = {node.node_id: node for node in nodes}
        with self.assertRaises(InfeasiblePlacement):
            validate_target_set(by_id, ["n1", "n3", "n5"], ResourceLimits())
        with self.assertRaises(InfeasiblePlacement):
            validate_target_set(by_id, ["n1", "n9", "n5"], ResourceLimits())

    def test_deletion_gate_requires_replacement_floor(self):
        nodes = six_nodes()
        by_id = {node.node_id: node for node in nodes}
        copies = [
            ReplicaCopy("old", "k#v1", "n1", "d", 10, "G1", ReplicaStatus.COMMITTED),
            ReplicaCopy("keep-1", "k#v1", "n2", "d", 10, "G2", ReplicaStatus.COMMITTED),
            ReplicaCopy("keep-2", "k#v1", "n4", "d", 10, "G2", ReplicaStatus.COMMITTED),
            ReplicaCopy("keep-3", "k#v1", "n5", "d", 10, "G2", ReplicaStatus.COMMITTED),
        ]
        safe, _ = deletion_is_safe(copies[0], copies, by_id, ResourceLimits(), "d")
        self.assertTrue(safe)

        only_three = copies[1:]
        safe, reason = deletion_is_safe(only_three[0], only_three, by_id, ResourceLimits(), "d")
        self.assertFalse(safe)
        self.assertIn("durable replicas", reason)


if __name__ == "__main__":
    unittest.main()
