import unittest

from placement_generation.models import ReplicaStatus, TaskPhase
from placement_generation.scenario import build_narrative_scenario


class NarrativeAcceptanceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.scenario = build_narrative_scenario()
        cls.report = cls.scenario.run()
        cls.versions = {version.uid: version for version in cls.scenario.versions}
        cls.tasks = {task.task_id: task for task in cls.scenario.tasks}

    def test_default_incident_completes_within_window(self):
        report = self.report
        self.assertTrue(report.success, report.reason)
        self.assertEqual(report.status, "COMPLETED")
        self.assertLessEqual(report.ticks_elapsed, report.window_ticks)
        self.assertEqual(report.current_generation_id, "G2")
        self.assertEqual(report.metadata_epoch, 3)

    def test_all_red_lines_and_budgets_pass(self):
        report = self.report
        for name, ok in report.invariants.items():
            self.assertTrue(ok, "invariant failed: %s" % name)
        for name, ok in report.budget_ok.items():
            self.assertTrue(ok, "budget check failed: %s" % name)
        self.assertTrue(report.slo_ok)
        self.assertGreaterEqual(report.slo["throughput_ratio"], 0.80)
        self.assertLessEqual(report.slo["read_p99_ratio"], 1.15)
        self.assertEqual(report.redundancy_violations, 0)
        self.assertGreaterEqual(report.min_live_failure_domains, 3)
        self.assertGreaterEqual(report.min_durable_replicas, 3)

    def test_each_object_version_has_one_g2_authority(self):
        expected = {
            "bucket/photo.jpg#v1": ["n2", "n4", "n6"],
            "bucket/report.pdf#v2": ["n2", "n4", "n6"],
            "bucket/data.bin#v1": ["n2", "n4", "n6"],
            "bucket/media.mov#v1": ["n2", "n4", "n5"],
            "bucket/logs.log#v1": ["n2", "n4", "n6"],
        }
        self.assertEqual(len(self.report.final_authority), len(expected))
        for record in self.report.final_authority:
            self.assertEqual(record["generation_id"], "G2")
            self.assertEqual(record["target_nodes"], expected[record["uid"]])
        for uid, target_nodes in expected.items():
            version = self.versions[uid]
            self.assertEqual(version.authority_generation_id, "G2")
            self.assertEqual([record["target_nodes"] for record in self.report.final_authority if record["uid"] == uid][0], target_nodes)

    def test_acknowledged_stale_write_is_recovered(self):
        version = self.versions["bucket/report.pdf#v2"]
        self.assertTrue(version.acknowledged_write)
        self.assertEqual(version.authority_generation_id, "G2")
        self.assertEqual(self.report.recovered_writes, 1)

        for node_id in ("n2", "n4", "n6"):
            copies = [copy for copy in version.copies if copy.node_id == node_id]
            self.assertEqual(len(copies), 1, node_id)
            copy = copies[0]
            self.assertTrue(copy.durable)
            self.assertEqual(copy.digest, version.digest)

        for node_id in ("n1", "n5"):
            copies = version.copies_on(node_id)
            self.assertTrue(copies, node_id)
            self.assertTrue(all(copy.status == ReplicaStatus.DELETED for copy in copies), node_id)

    def test_duplicate_authority_claims_merge_into_new_generation(self):
        self.assertEqual(self.report.merged_duplicate_versions, 1)
        self.assertEqual(self.report.authority_claims_resolved, 3)
        data = self.versions["bucket/data.bin#v1"]
        self.assertEqual(data.authority_generation_id, "G2")
        reused_n4 = data.copies_on("n4")
        self.assertEqual(len(reused_n4), 1)
        self.assertEqual(reused_n4[0].generation_id, "G1")
        self.assertEqual(reused_n4[0].status, ReplicaStatus.COMMITTED)

        old_commit = self.tasks["T-R1-DATA-N4-COMMIT"]
        self.assertEqual(old_commit.phase, TaskPhase.REJECTED)
        self.assertIn("stale placement generation", old_commit.error)
        self.assertGreaterEqual(self.report.fence_rejections, 1)

    def test_old_inflight_tasks_are_cancelled_not_committed(self):
        for task_id in (
            "T-R1-PHOTO-N4",
            "T-R1-LOGS-N4",
            "T-R1-MEDIA-N1",
        ):
            task = self.tasks[task_id]
            self.assertEqual(task.phase, TaskPhase.CANCELLED, task_id)
            self.assertIsNone(task.completed_tick)

    def test_scheduler_never_exceeds_tick_budgets(self):
        limits = self.scenario.limits
        self.assertLessEqual(self.report.peak_active_tasks, limits.max_active_tasks)
        self.assertLessEqual(
            self.report.metadata_memory_peak_bytes,
            limits.metadata_memory_bytes,
        )
        for metric in self.report.tick_metrics:
            self.assertLessEqual(
                metric["migration_bytes"],
                limits.bandwidth_bytes_per_tick,
            )
            self.assertLessEqual(metric["running_tasks"], limits.max_active_tasks)

    def test_deterministic_seeds_remain_safe(self):
        for seed in range(12):
            report = build_narrative_scenario().run(seed=seed)
            self.assertTrue(report.success, "seed=%s reason=%s" % (seed, report.reason))
            self.assertTrue(report.slo_ok, "seed=%s slo=%s" % (seed, report.slo))
            self.assertTrue(
                all(report.invariants.values()),
                "seed=%s invariants=%s" % (seed, report.invariants),
            )


if __name__ == "__main__":
    unittest.main()
