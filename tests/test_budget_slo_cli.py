import io
import json
import subprocess
import sys
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from placement_generation.cli import main as cli_main
from placement_generation.errors import MetadataBudgetExceeded
from placement_generation.models import ResourceLimits
from placement_generation.scenario import build_narrative_scenario
from placement_generation.slo import MIB, SLOThrottler, WorkloadMonitor


ROOT = Path(__file__).resolve().parents[1]


class WindowAndBudgetTests(unittest.TestCase):
    def test_tight_window_returns_failed_report_not_exception(self):
        limits = ResourceLimits(
            maintenance_window_seconds=1,
            migration_bandwidth_limit_bps=1,
            max_active_tasks=8,
            metadata_memory_bytes=16 * MIB,
            seed=1,
        )
        report = build_narrative_scenario(limits).run()
        self.assertFalse(report.success)
        self.assertEqual(report.status, "WINDOW_EXCEEDED")
        self.assertTrue(report.unresolved)

    def test_small_task_cap_is_respected_and_still_completes(self):
        limits = ResourceLimits(
            maintenance_window_seconds=40,
            migration_bandwidth_limit_bps=64 * MIB,
            max_active_tasks=2,
            max_active_tasks_per_source=1,
            metadata_memory_bytes=16 * MIB,
            seed=2,
        )
        report = build_narrative_scenario(limits).run()
        self.assertTrue(report.success, report.reason)
        self.assertLessEqual(report.peak_active_tasks, 2)
        self.assertLessEqual(report.bandwidth_peak_bytes_per_tick, 64 * MIB)
        self.assertTrue(report.slo_ok)

    def test_metadata_budget_cap_is_hard_at_publication(self):
        limits = ResourceLimits(metadata_memory_bytes=256)
        with self.assertRaises(MetadataBudgetExceeded):
            build_narrative_scenario(limits)


class SLOModelTests(unittest.TestCase):
    def test_throttler_reserves_throughput_floor(self):
        limits = ResourceLimits(max_active_tasks=8)
        throttler = SLOThrottler(limits)
        allowance = throttler.bandwidth_allowance(8)
        self.assertLessEqual(allowance, limits.bandwidth_bytes_per_tick)
        migration_units = (
            8 * limits.task_service_units
            + allowance / float(MIB) * limits.migration_byte_service_units_per_mib
        )
        reserved_budget = (
            limits.baseline_ops_per_tick
            * (1.0 - limits.throughput_floor_ratio)
            * limits.slo_safety_factor
        )
        self.assertLessEqual(migration_units, reserved_budget + 1e-9)

    def test_idle_workload_keeps_full_throughput(self):
        monitor = WorkloadMonitor(ResourceLimits(), seed=3)
        metric = monitor.tick(
            tick=1,
            migration_bytes=0,
            running_tasks=0,
            bandwidth_allowance=ResourceLimits().bandwidth_bytes_per_tick,
            throttle_factor=1.0,
        )
        self.assertEqual(metric.completed_ops, ResourceLimits().baseline_ops_per_tick)
        self.assertAlmostEqual(monitor.throughput_ratio(), 1.0)
        self.assertLessEqual(monitor.final_read_p99(), 21.0)


class CLITests(unittest.TestCase):
    def test_demo_json_command(self):
        output = io.StringIO()
        with redirect_stdout(output):
            code = cli_main(["demo", "--format", "json"])
        self.assertEqual(code, 0)
        payload = json.loads(output.getvalue())
        self.assertTrue(payload["success"])
        self.assertEqual(payload["status"], "COMPLETED")

    def test_acceptance_subprocess(self):
        result = subprocess.run(
            [sys.executable, "-m", "placement_generation.cli", "acceptance"],
            cwd=str(ROOT),
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("ACCEPTANCE PASS", result.stdout)


if __name__ == "__main__":
    unittest.main()
