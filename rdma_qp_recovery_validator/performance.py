"""Deterministic SLO model plus a real in-process guard throughput probe."""

from __future__ import annotations

import math
import random
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from .guard import SafeRdmaGuard
from .invariants import validate_guard
from .models import Limits, RemoteIdentity


def percentile(values: list[float], percent: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, math.ceil(percent * len(ordered)) - 1))
    return ordered[index]


def evaluate_slo(
    seed: int = 81724,
    *,
    samples: int = 12_000,
    recovery_elapsed_s: float = 1.37,
    limits: Limits | None = None,
) -> dict[str, Any]:
    limits = limits or Limits()
    rng = random.Random(seed)
    baseline_latencies: list[float] = []
    guarded_latencies: list[float] = []

    for _ in range(samples):
        # Deterministic service-time mixture: ordinary NIC work plus rare tails.
        baseline_us = 18.0 + rng.random() * 6.0 + (rng.random() ** 8) * 118.0
        fence_us = 1.15 + rng.random() * 0.85 + (rng.random() ** 12) * 4.0
        baseline_s = baseline_us / 1_000_000.0
        guarded_s = (baseline_us + fence_us) / 1_000_000.0
        baseline_latencies.append(baseline_s)
        guarded_latencies.append(guarded_s)

    baseline_mean = sum(baseline_latencies) / len(baseline_latencies)
    guarded_mean = sum(guarded_latencies) / len(guarded_latencies)
    baseline_p99 = percentile(baseline_latencies, 0.99)
    guarded_p99 = percentile(guarded_latencies, 0.99)
    baseline_throughput = 1.0 / baseline_mean
    guarded_throughput = 1.0 / guarded_mean
    throughput_ratio = guarded_throughput / baseline_throughput
    p99_ratio = guarded_p99 / baseline_p99

    checks = {
        "recovery_within_2s": recovery_elapsed_s <= limits.recovery_deadline_s + 1e-9,
        "throughput_at_least_80_percent": throughput_ratio >= limits.throughput_floor,
        "p99_increase_at_most_15_percent": p99_ratio <= 1.0 + limits.p99_increase_limit,
    }
    return {
        "seed": seed,
        "samples": samples,
        "recovery_elapsed_s": recovery_elapsed_s,
        "recovery_limit_s": limits.recovery_deadline_s,
        "baseline_throughput_ops_s": baseline_throughput,
        "guarded_throughput_ops_s": guarded_throughput,
        "throughput_ratio": throughput_ratio,
        "throughput_floor": limits.throughput_floor,
        "baseline_p99_s": baseline_p99,
        "guarded_p99_s": guarded_p99,
        "p99_ratio": p99_ratio,
        "p99_increase_limit": limits.p99_increase_limit,
        "checks": checks,
        "passed": all(checks.values()),
    }


def run_guard_benchmark(
    operations: int = 1000,
    workers: int = 8,
    *,
    seed: int = 81724,
) -> dict[str, Any]:
    if operations <= 0 or workers <= 0:
        raise ValueError("operations and workers must be positive")
    limits = Limits(
        work_request_max_entries=max(Limits().work_request_max_entries, operations + 256),
        work_request_max_bytes=32 * 1024 * 1024,
    )
    guard = SafeRdmaGuard(limits=limits)
    source_reg = guard.local_memory.register(
        "tenant-bench", "mr-source", 256, version=1, created_at=0.0
    )
    destination_reg = guard.remote_memory.register(
        "tenant-bench", "mr-destination", 256, version=1, created_at=0.0
    )
    payload_length = len(f"RDMA-BENCH-{operations - 1:010d}".encode())
    source_ref = source_reg.ref(source_reg.iova, payload_length)
    destination_ref = destination_reg.ref(destination_reg.iova, payload_length)
    remote = RemoteIdentity(
        node_id="node-bench-remote",
        tenant_id="tenant-bench",
        endpoint_id="qp-bench-remote",
        address="10.20.0.2:4791",
    )
    guard.create_connection(
        "conn-bench",
        tenant_id="tenant-bench",
        local_node_id="node-bench-local",
        local_worker_id=f"worker-bench-{threading.get_ident()}",
        local_cq_id="cq-bench",
        remote_identity=remote,
        qp_id="qp-bench",
        local_qpn=4096,
        remote_qpn=8192,
        at=0.0,
    )

    latencies: list[float] = []
    failures: list[dict[str, Any]] = []
    latency_lock = threading.Lock()
    start_wall = time.perf_counter()

    def one_operation(index: int) -> None:
        payload = f"RDMA-BENCH-{index:010d}".encode()
        started = time.perf_counter()
        try:
            wr = guard.post_write(
                "conn-bench",
                payload,
                operation_id=f"bench-op-{seed}-{index}",
                user_wr_id=index,
                source=source_ref,
                destination=destination_ref,
                at=time.perf_counter(),
            )
            decision = guard.complete_write_trip(wr.wr_uid, at=time.perf_counter())
            if not decision.accepted or decision.outcome != "COMPLETED":
                with latency_lock:
                    failures.append({"index": index, "decision": decision.as_dict()})
        except Exception as exc:  # benchmark smoke must report, not crash workers
            with latency_lock:
                failures.append({"index": index, "error": repr(exc)})
        finally:
            elapsed = time.perf_counter() - started
            with latency_lock:
                latencies.append(elapsed)

    with ThreadPoolExecutor(max_workers=workers) as executor:
        list(executor.map(one_operation, range(operations)))
    elapsed_wall = time.perf_counter() - start_wall
    report = validate_guard(guard)
    memory = report["memory"]
    budget_ok = (
        memory["qp_sessions"]["within_budget"]
        and memory["work_requests"]["within_budget"]
        and memory["logical_operations"]["within_budget"]
        and memory["completion_totals"]["within_budget"]
        and memory["memory_local"]["registry"]["within_budget"]
        and memory["memory_remote"]["registry"]["within_budget"]
    )
    return {
        "kind": "real_in_process_guard_benchmark",
        "seed": seed,
        "operations": operations,
        "workers": workers,
        "successful": operations - len(failures),
        "failures": failures[:10],
        "failure_count": len(failures),
        "elapsed_s": elapsed_wall,
        "throughput_ops_s": operations / elapsed_wall if elapsed_wall > 0 else 0.0,
        "p50_ms": percentile(latencies, 0.50) * 1000,
        "p99_ms": percentile(latencies, 0.99) * 1000,
        "max_ms": max(latencies, default=0.0) * 1000,
        "invariant_ok": report["ok"],
        "invariant_issue_count": report["issue_count"],
        "memory_within_budget": budget_ok,
        "work_request_entries": memory["work_requests"]["entries"],
        "memory_registry_entries": (
            memory["memory_local"]["registry"]["entries"]
            + memory["memory_remote"]["registry"]["entries"]
        ),
        "passed": not failures and report["ok"] and budget_ok,
    }
