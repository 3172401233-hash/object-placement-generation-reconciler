"""Command-line demo and acceptance runner.

Examples:
    python -m placement_generation.cli demo
    python -m placement_generation.cli demo --format json --out report.json
    python -m placement_generation.cli acceptance
"""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any, Dict, Optional

from .scenario import build_narrative_scenario


def _human_report(report: Dict[str, Any], scenario_name: str) -> str:
    lines = []
    lines.append("对象放置代次协调器：%s" % scenario_name)
    lines.append("=" * 72)
    lines.append("结果: %s (success=%s)" % (report["status"], report["success"]))
    if report.get("reason"):
        lines.append("原因: %s" % report["reason"])
    lines.append("当前权威代次: %s; metadata epoch=%s" % (
        report["current_generation_id"], report["metadata_epoch"]
    ))
    lines.append("维护窗口: %s/%s ticks" % (
        report["ticks_elapsed"], report["window_ticks"]
    ))
    lines.append("对象版本: 总数=%s, 已发布权威=%s, 确认写入恢复=%s, 重复权威合并=%s" % (
        report["objects_total"],
        report["objects_authoritative"],
        report["recovered_writes"],
        report["merged_duplicate_versions"],
    ))
    task_counts = report["tasks"]
    lines.append("任务: 总=%s DONE=%s REJECTED=%s CANCELLED=%s FAILED=%s" % (
        task_counts["total"], task_counts["completed"], task_counts["rejected"],
        task_counts["cancelled"], task_counts["failed"],
    ))
    lines.append("迁移字节: %s MiB; 旧副本退役=%s; 旧代次提交被栅栏拒绝=%s" % (
        report["bytes_migrated"] / (1024 * 1024),
        report["copies_retired"],
        report["fence_rejections"],
    ))
    budget = report["budget"]
    lines.append("预算峰值: 带宽=%s/%s MiB/tick; 并发任务=%s/%s; 元数据内存=%s/%s KiB" % (
        round(budget["bandwidth_peak_bytes_per_tick"] / (1024 * 1024), 2),
        round(budget["bandwidth_limit_bytes_per_tick"] / (1024 * 1024), 2),
        budget["peak_active_tasks"], budget["max_active_tasks"],
        round(budget["metadata_memory_peak_bytes"] / 1024, 1),
        round(budget["metadata_memory_limit_bytes"] / 1024, 1),
    ))
    slo = report["slo"]
    lines.append("SLO: 吞吐比例=%.4f (>=%.2f); 读P99=%.2fms vs 基线%.2fms, 比值=%.4f (<=%.2f)" % (
        slo["throughput_ratio"], slo["throughput_floor_ratio"],
        slo["read_p99_ms"], slo["baseline_read_p99_ms"],
        slo["read_p99_ratio"], slo["read_p99_max_ratio"],
    ))
    floor = report["redundancy_floor"]
    lines.append("冗余下限: 最少耐久副本=%s (要求%s); 最少故障域=%s (要求%s); 违规计数=%s" % (
        floor["min_durable_replicas"], floor["required_replicas"],
        floor["min_live_failure_domains"], floor["required_failure_domains"],
        report["redundancy_violations"],
    ))
    lines.append("不变量:")
    for name, ok in report["invariants"].items():
        lines.append("  [%s] %s" % ("PASS" if ok else "FAIL", name))
    lines.append("预算检查:")
    for name, ok in report["budget"]["checks"].items():
        lines.append("  [%s] %s" % ("PASS" if ok else "FAIL", name))
    if report.get("unresolved"):
        lines.append("未解决项: %s" % ", ".join(report["unresolved"]))
    lines.append("\n最终权威放置:")
    for authority in report["final_authority"]:
        lines.append("  %s %s -> %s (%s)" % (
            authority["key"], authority["version_id"],
            ",".join(authority["target_nodes"]), authority["generation_id"],
        ))
    return "\n".join(lines)


def _run_demo(args: argparse.Namespace) -> int:
    scenario = build_narrative_scenario()
    report = scenario.run()
    payload = report.to_dict()
    if args.format == "json":
        output = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True)
        if args.out:
            with open(args.out, "w", encoding="utf-8") as handle:
                handle.write(output + "\n")
        else:
            print(output)
    else:
        print(_human_report(payload, scenario.name))
        if args.out:
            with open(args.out, "w", encoding="utf-8") as handle:
                json.dump(payload, handle, ensure_ascii=False, indent=2, sort_keys=True)
                handle.write("\n")
            print("\nJSON report written to %s" % args.out)
    return 0 if report.success else 1


def _run_acceptance(args: argparse.Namespace) -> int:
    scenario = build_narrative_scenario()
    report = scenario.run()
    payload = report.to_dict()
    if args.format == "json":
        print(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True))
    else:
        print(_human_report(payload, scenario.name))
        print("\nACCEPTANCE %s" % ("PASS" if report.success else "FAIL"))
    return 0 if report.success else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m placement_generation.cli",
        description="Object placement generation reconciler simulator",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    demo = subparsers.add_parser("demo", help="run the built-in overlap incident")
    demo.add_argument("--format", choices=["text", "json"], default="text")
    demo.add_argument("--out", help="write full JSON report to this path")
    demo.set_defaults(func=_run_demo)

    acceptance = subparsers.add_parser("acceptance", help="run deterministic acceptance checks")
    acceptance.add_argument("--format", choices=["text", "json"], default="text")
    acceptance.set_defaults(func=_run_acceptance)
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
