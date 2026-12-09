"""Deterministic foreground workload and SLO accounting.

The simulator does not perform real network I/O.  It models the shared service
capacity consumed by migration tasks and records deterministic read-latency
samples.  The scheduler uses the same accounting to leave at least the required
foreground throughput reserve.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Dict, List, Optional

from .models import ResourceLimits


MIB = 1024 * 1024


class DeterministicRandom:
    """Small xorshift/LCG generator so acceptance runs are reproducible."""

    def __init__(self, seed: int):
        self.state = int(seed) & 0xFFFFFFFF or 1

    def next_u32(self) -> int:
        self.state = (1664525 * self.state + 1013904223) & 0xFFFFFFFF
        return self.state

    def uniform(self, low: float, high: float) -> float:
        return low + (self.next_u32() / float(1 << 32)) * (high - low)


@dataclass
class TickMetric:
    tick: int
    migration_bytes: int
    running_tasks: int
    bandwidth_allowance: int
    throttle_factor: float
    completed_ops: int
    backlog_ops: int
    throughput_ratio_cumulative: float
    recent_read_p99_ms: Optional[float]
    latency_overhead_ms: float

    def to_dict(self) -> Dict[str, object]:
        return {
            "tick": self.tick,
            "migration_bytes": self.migration_bytes,
            "running_tasks": self.running_tasks,
            "bandwidth_allowance": self.bandwidth_allowance,
            "throttle_factor": round(self.throttle_factor, 6),
            "completed_ops": self.completed_ops,
            "backlog_ops": self.backlog_ops,
            "throughput_ratio_cumulative": round(self.throughput_ratio_cumulative, 6),
            "recent_read_p99_ms": None if self.recent_read_p99_ms is None else round(self.recent_read_p99_ms, 4),
            "latency_overhead_ms": round(self.latency_overhead_ms, 4),
        }


def percentile_nearest_rank(values: List[float], ratio: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = int(math.ceil(ratio * len(ordered))) - 1
    index = max(0, min(len(ordered) - 1, index))
    return ordered[index]


class WorkloadMonitor:
    def __init__(self, limits: ResourceLimits, seed: Optional[int] = None):
        self.limits = limits
        self.random = DeterministicRandom(seed if seed is not None else limits.seed)
        self.read_latencies_ms: List[float] = []
        self.completed_ops = 0
        self.expected_ops = 0
        self.backlog_ops = 0
        self.baseline_read_p99_ms = limits.baseline_read_p99_ms
        self._measure_baseline_p99()

    def _sample_read_latency(self, overhead_ms: float = 0.0) -> float:
        jitter = self.random.uniform(-1.0, 1.0)
        return 18.0 + jitter + overhead_ms

    def _measure_baseline_p99(self, samples: int = 300) -> None:
        baseline_samples = [self._sample_read_latency(0.0) for _ in range(samples)]
        self.baseline_read_p99_ms = percentile_nearest_rank(baseline_samples, 0.99)

    def latency_overhead(self, migration_bytes: int, running_tasks: int) -> float:
        hard_bw = max(1, self.limits.bandwidth_bytes_per_tick)
        bandwidth_utilization = min(1.0, migration_bytes / float(hard_bw))
        task_utilization = min(
            1.0,
            running_tasks / float(max(1, self.limits.max_active_tasks)),
        )
        # At the configured hard limits the modeled P99 additive overhead is
        # below the 15% headroom around the deterministic baseline P99.
        return 1.2 * bandwidth_utilization + 0.6 * task_utilization

    def tick(
        self,
        tick: int,
        migration_bytes: int,
        running_tasks: int,
        bandwidth_allowance: int,
        throttle_factor: float,
    ) -> TickMetric:
        limits = self.limits
        arrivals = limits.baseline_ops_per_tick
        self.expected_ops += arrivals

        migration_units = (
            running_tasks * limits.task_service_units
            + (migration_bytes / float(MIB)) * limits.migration_byte_service_units_per_mib
        )
        available_capacity = max(
            0.0,
            float(limits.service_capacity_ops_per_tick) - migration_units,
        )

        backlog_before = self.backlog_ops + arrivals
        served = min(backlog_before, int(math.floor(available_capacity)))
        self.backlog_ops = backlog_before - served
        self.completed_ops += served

        overhead = self.latency_overhead(migration_bytes, running_tasks)
        for _ in range(limits.read_samples_per_tick):
            self.read_latencies_ms.append(self._sample_read_latency(overhead))

        recent_window = self.read_latencies_ms[-max(limits.read_samples_per_tick * 10, 100):]
        recent_p99 = percentile_nearest_rank(recent_window, 0.99)
        throughput_ratio = self.completed_ops / float(self.expected_ops) if self.expected_ops else 1.0

        return TickMetric(
            tick=tick,
            migration_bytes=int(migration_bytes),
            running_tasks=int(running_tasks),
            bandwidth_allowance=int(bandwidth_allowance),
            throttle_factor=float(throttle_factor),
            completed_ops=self.completed_ops,
            backlog_ops=self.backlog_ops,
            throughput_ratio_cumulative=throughput_ratio,
            recent_read_p99_ms=recent_p99,
            latency_overhead_ms=overhead,
        )

    def final_read_p99(self) -> float:
        return percentile_nearest_rank(self.read_latencies_ms, 0.99)

    def throughput_ratio(self) -> float:
        if self.expected_ops <= 0:
            return 1.0
        return self.completed_ops / float(self.expected_ops)

    def slo_snapshot(self) -> Dict[str, float]:
        read_p99 = self.final_read_p99()
        return {
            "baseline_read_p99_ms": round(self.baseline_read_p99_ms, 4),
            "read_p99_ms": round(read_p99, 4),
            "read_p99_ratio": round(read_p99 / self.baseline_read_p99_ms, 6)
            if self.baseline_read_p99_ms
            else 1.0,
            "throughput_ratio": round(self.throughput_ratio(), 6),
            "completed_ops": float(self.completed_ops),
            "expected_ops": float(self.expected_ops),
            "backlog_ops": float(self.backlog_ops),
        }


class SLOThrottler:
    """Adaptive guard that reduces migration rate if recent P99 grows."""

    def __init__(self, limits: ResourceLimits):
        self.limits = limits
        self.factor = 1.0
        self.last_recent_p99_ratio = 1.0

    def update(self, recent_p99_ms: Optional[float]) -> None:
        if recent_p99_ms is None:
            return
        baseline = self.limits.baseline_read_p99_ms
        ratio = recent_p99_ms / baseline if baseline else 1.0
        self.last_recent_p99_ratio = ratio
        warning_ratio = self.limits.read_p99_max_ratio * 0.97
        if ratio > warning_ratio:
            self.factor = max(0.25, self.factor * 0.8)
        elif ratio < self.limits.read_p99_max_ratio * 0.90:
            self.factor = min(1.0, self.factor * 1.05)

    def bandwidth_allowance(self, active_tasks: int) -> int:
        limits = self.limits
        hard_limit = limits.bandwidth_bytes_per_tick
        throughput_budget_units = (
            limits.baseline_ops_per_tick
            * (1.0 - limits.throughput_floor_ratio)
            * limits.slo_safety_factor
        )
        byte_budget_units = max(
            0.0,
            throughput_budget_units - active_tasks * limits.task_service_units,
        )
        slo_byte_limit = int(
            byte_budget_units / max(1e-9, limits.migration_byte_service_units_per_mib) * MIB
        )
        allowance = min(hard_limit, slo_byte_limit)
        return max(0, int(allowance * self.factor))
