"""Command-line entry point for acceptance, demo and benchmark commands."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Sequence

from .performance import run_guard_benchmark
from .scenario import DEFAULT_SEED, run_acceptance


def _write_json(path: str | None, payload: object) -> None:
    if not path:
        return
    output = Path(path)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=False) + "\n")


def print_acceptance_text(report: dict[str, object]) -> None:
    summary = report["summary"]
    print("RDMA QP Error Recovery Validator")
    print(f"seed={report['seed']} success={report['success']} "
          f"checks={summary['passed_check_count']}/{summary['check_count']}")
    print(
        f"recovery={summary['recovery_elapsed_s']:.2f}s "
        f"dead_termination={summary['dead_connection_termination_s']:.2f}s "
        f"unaffected_completions={summary['unaffected_completions']} "
        f"stale_cqes_rejected={summary['stale_completions_rejected']} "
        f"cross_tenant_denials={summary['cross_tenant_denials']}"
    )
    performance = report["performance"]
    print(
        f"SLO throughput_ratio={performance['throughput_ratio']:.4f} "
        f"(floor {performance['throughput_floor']:.2f}); "
        f"P99_ratio={performance['p99_ratio']:.4f} "
        f"(limit {1 + performance['p99_increase_limit']:.2f})"
    )
    for check in report["checks"]:
        marker = "PASS" if check["passed"] else "FAIL"
        print(f"[{marker}] {check['name']}")
        if not check["passed"]:
            detail = check.get("detail", {})
            print(json.dumps(detail, ensure_ascii=False, indent=2)[:4000])


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m rdma_qp_recovery_validator",
        description="Deterministic RDMA QP error-recovery and fencing validator",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    acceptance = subparsers.add_parser("acceptance", help="run deterministic acceptance checks")
    acceptance.add_argument("--seed", type=int, default=DEFAULT_SEED)
    acceptance.add_argument("--json", type=str, default="artifacts/acceptance-report.json")
    acceptance.add_argument("--quick", action="store_true", help="skip the small real-thread probe")

    demo = subparsers.add_parser("demo", help="print a Chinese-friendly acceptance summary")
    demo.add_argument("--seed", type=int, default=DEFAULT_SEED)
    demo.add_argument("--quick", action="store_true")

    benchmark = subparsers.add_parser("benchmark", help="run a real in-process guard probe")
    benchmark.add_argument("--operations", type=int, default=1000)
    benchmark.add_argument("--workers", type=int, default=8)
    benchmark.add_argument("--seed", type=int, default=DEFAULT_SEED)
    benchmark.add_argument("--json", type=str, default="artifacts/benchmark.json")

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command in {"acceptance", "demo"}:
        report = run_acceptance(args.seed, include_real_probe=not args.quick)
        if args.command == "acceptance":
            _write_json(args.json, report)
        print_acceptance_text(report)
        if args.command == "acceptance" and args.json:
            print(f"report written to {args.json}")
        return 0 if report["success"] else 1

    if args.command == "benchmark":
        result = run_guard_benchmark(
            operations=args.operations,
            workers=args.workers,
            seed=args.seed,
        )
        _write_json(args.json, result)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        if args.json:
            print(f"benchmark written to {args.json}")
        return 0 if result.get("passed") else 1

    parser.error(f"unknown command {args.command}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
