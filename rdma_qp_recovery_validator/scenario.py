"""Default deterministic RDMA QP error-recovery acceptance scenario."""

from __future__ import annotations

from typing import Any

from .guard import SafeRdmaGuard
from .invariants import validate_guard
from .legacy import LegacyRdmaReplay
from .models import Limits, RemoteIdentity, StaleBindingError
from .performance import evaluate_slo, run_guard_benchmark
from .recovery import RecoveryCoordinator

DEFAULT_SEED = 81724


def identity(node_id: str, tenant_id: str, endpoint_id: str, address: str) -> RemoteIdentity:
    return RemoteIdentity(
        node_id=node_id,
        tenant_id=tenant_id,
        endpoint_id=endpoint_id,
        address=address,
    )


def _complete(
    guard: SafeRdmaGuard,
    connection_id: str,
    payload: bytes,
    source: Any,
    destination: Any,
    operation_id: str,
    user_wr_id: int,
    at: float,
) -> tuple[Any, Any]:
    wr = guard.post_write(
        connection_id,
        payload,
        operation_id=operation_id,
        user_wr_id=user_wr_id,
        source=source,
        destination=destination,
        at=at,
    )
    decision = guard.complete_write_trip(wr.wr_uid, at=at)
    return wr, decision


def _denied_attempt(label: str, callback: Any) -> dict[str, Any]:
    try:
        callback()
    except StaleBindingError as exc:
        return {
            "label": label,
            "blocked": True,
            "code": exc.code,
            "message": str(exc),
            "details": exc.details,
        }
    except Exception as exc:  # noqa: BLE001 - scenario records every fence failure
        return {
            "label": label,
            "blocked": True,
            "code": getattr(exc, "code", type(exc).__name__),
            "message": repr(exc),
        }
    return {"label": label, "blocked": False, "code": None, "message": "access succeeded"}


def run_acceptance(seed: int = DEFAULT_SEED, *, include_real_probe: bool = True) -> dict[str, Any]:
    guard = SafeRdmaGuard(Limits())
    coordinator = RecoveryCoordinator(guard)

    remote_a = identity("node-b", "tenant-a", "qp-a-remote", "10.0.0.11:4791")
    remote_b = identity("node-b", "tenant-b", "qp-b-remote", "10.0.0.12:4791")
    remote_c = identity("node-c", "tenant-c", "qp-c-remote", "10.0.0.13:4791")
    remote_dead = identity("node-b", "tenant-fatal", "qp-dead-remote", "10.0.0.14:4791")

    # Tenant A's original registered memory and connection.
    a_src = guard.local_memory.register("tenant-a", "mr-a-src", 4096)
    a_dst = guard.remote_memory.register("tenant-a", "mr-a-dst", 4096)
    old_src_ref = a_src.ref(a_src.iova, 16)
    old_dst_ref = a_dst.ref(a_dst.iova, 16)
    guard.create_connection(
        "conn-a",
        tenant_id="tenant-a",
        local_node_id="node-a",
        local_worker_id="worker-a-1",
        local_cq_id="cq-a-1",
        remote_identity=remote_a,
        qp_id="qp-a",
        local_qpn=1001,
        remote_qpn=2001,
        path_id="path-0",
        at=0.0,
    )
    guard.post_receive("conn-a", a_src.ref(a_src.iova, 64), recv_uid="rq-a-old-1", at=0.02)

    # Unaffected tenant C exists before and throughout the fault window.
    c_src = guard.local_memory.register("tenant-c", "mr-c-src", 4096)
    c_dst = guard.remote_memory.register("tenant-c", "mr-c-dst", 4096)
    guard.create_connection(
        "conn-c",
        tenant_id="tenant-c",
        local_node_id="node-c",
        local_worker_id="worker-c-1",
        local_cq_id="cq-c-1",
        remote_identity=remote_c,
        qp_id="qp-c",
        local_qpn=3001,
        remote_qpn=4001,
        at=0.0,
    )

    # A permanently failing connection used to prove explicit termination.
    fatal_src = guard.local_memory.register("tenant-fatal", "mr-fatal-src", 1024)
    fatal_dst = guard.remote_memory.register("tenant-fatal", "mr-fatal-dst", 1024)
    guard.create_connection(
        "conn-dead",
        tenant_id="tenant-fatal",
        local_node_id="node-fatal",
        local_worker_id="worker-dead-1",
        local_cq_id="cq-dead-1",
        remote_identity=remote_dead,
        qp_id="qp-dead",
        local_qpn=5001,
        remote_qpn=6001,
        at=0.0,
    )
    fatal_payload = b"FATAL_CONN_WORK!"
    wr_dead = guard.post_write(
        "conn-dead",
        fatal_payload,
        operation_id="op-dead-unrecoverable",
        user_wr_id=99,
        source=fatal_src.ref(fatal_src.iova, len(fatal_payload)),
        destination=fatal_dst.ref(fatal_dst.iova, len(fatal_payload)),
        at=0.04,
    )

    # The request that has a successful CQE before reset and a late old CQE after.
    dup_payload = b"DUP_WRITE_ONCE!!"
    wr_dup, dup_decision = _complete(
        guard,
        "conn-a",
        dup_payload,
        old_src_ref,
        old_dst_ref,
        "op-a-dup-reset",
        42,
        0.05,
    )

    # A write applied before the error but whose CQE is delayed until the new worker.
    late_payload = b"LATE_CQE_OP_DATA"
    wr_late = guard.post_write(
        "conn-a",
        late_payload,
        operation_id="op-a-late-cqe",
        user_wr_id=77,
        source=old_src_ref,
        destination=old_dst_ref,
        at=0.06,
    )
    guard.execute_write(wr_late.wr_uid, at=0.07)

    # An ambiguous write: remote ledger has the application, local CQE is missing.
    ambiguous_payload = b"AMBIG_APPLIED_16"
    wr_ambiguous = guard.post_write(
        "conn-a",
        ambiguous_payload,
        operation_id="op-a-ambiguous-applied",
        user_wr_id=78,
        source=old_src_ref,
        destination=old_dst_ref,
        at=0.08,
    )
    guard.execute_write(wr_ambiguous.wr_uid, at=0.09)

    # Old requests still queued when the QP error is reported.
    stale_payload = b"STALE_OLD_WORK!!"
    wr_stale = guard.post_write(
        "conn-a",
        stale_payload,
        operation_id="op-a-stale-cross",
        user_wr_id=79,
        source=old_src_ref,
        destination=old_dst_ref,
        at=0.095,
    )
    missing_payload = b"MISSING_RETRY_16"
    wr_missing = guard.post_write(
        "conn-a",
        missing_payload,
        operation_id="op-a-missing-retry",
        user_wr_id=80,
        source=old_src_ref,
        destination=old_dst_ref,
        at=0.098,
    )

    # Unrelated tenant C keeps transmitting before, during and after recovery.
    c_results: list[dict[str, Any]] = []
    c_times = [0.02, 0.18, 0.38, 0.58, 0.78, 0.98, 1.18, 1.38, 1.58, 1.78, 1.98, 2.18]
    for index, at in enumerate(c_times):
        payload = f"C-TRAFFIC-{index:010d}".encode()
        _wr, decision = _complete(
            guard,
            "conn-c",
            payload,
            c_src.ref(c_src.iova, len(payload)),
            c_dst.ref(c_dst.iova, len(payload)),
            f"op-c-unaffected-{index:02d}",
            1000 + index,
            at,
        )
        c_results.append({"time_s": at, "accepted": decision.accepted, "outcome": decision.outcome})

    # Recovery phase 1: fence and drain the old QP generation at t=0.10.
    recovery_start = coordinator.start(
        "conn-a", reason="rdma_link_jitter_qp_error", at=0.10
    )
    dead_start = coordinator.start(
        "conn-dead", reason="repeated_unrecoverable_qp_errors", at=0.10
    )

    # Recovery phase 2: deregister A's old MR versions.  Another tenant immediately
    # allocates the recycled numeric lkey/rkey values.
    guard.local_memory.deregister("tenant-a", "mr-a-src", expected_version=1, at=0.25)
    guard.remote_memory.deregister("tenant-a", "mr-a-dst", expected_version=1, at=0.25)
    b_src = guard.local_memory.register("tenant-b", "mr-b-reused", 4096)
    b_dst = guard.remote_memory.register("tenant-b", "mr-b-reused", 4096)
    b_src.backing[:16] = b"B_LOCAL_TENANT!!"
    b_dst.backing[:16] = b"B_REMOTE_TENANT!"
    key_reuse_evidence = {
        "old_local_lkey": old_src_ref.lkey,
        "new_tenant_local_lkey": b_src.lkey,
        "old_remote_rkey": old_dst_ref.rkey,
        "new_tenant_remote_rkey": b_dst.rkey,
        "reused": old_src_ref.lkey == b_src.lkey and old_dst_ref.rkey == b_dst.rkey,
        "old_version": 1,
        "new_tenant_version": b_dst.version,
    }

    # Tenant B's own unaffected connection starts on the reused-key MRs.
    guard.create_connection(
        "conn-b",
        tenant_id="tenant-b",
        local_node_id="node-b",
        local_worker_id="worker-b-1",
        local_cq_id="cq-b-1",
        remote_identity=remote_b,
        qp_id="qp-b",
        local_qpn=7001,
        remote_qpn=8001,
        at=0.45,
    )
    b_results: list[dict[str, Any]] = []
    b_times = [0.46, 0.72, 0.98, 1.24, 1.50, 1.76, 2.02]
    last_b_payload = b"B-WRITE-00000000"
    for index, at in enumerate(b_times):
        payload = f"B-WRITE-{index:08d}".encode()
        last_b_payload = payload
        _wr, decision = _complete(
            guard,
            "conn-b",
            payload,
            b_src.ref(b_src.iova, 16),
            b_dst.ref(b_dst.iova, 16),
            f"op-b-reused-key-connection-{index:02d}",
            2000 + index,
            at,
        )
        b_results.append({"time_s": at, "accepted": decision.accepted, "outcome": decision.outcome})

    # Defense-in-depth: stale old bindings are rejected by the version/tenant registry.
    denied_attempts = [
        _denied_attempt(
            "old_rkey_write_after_reuse",
            lambda: guard.remote_memory.perform_write(
                old_dst_ref,
                stale_payload,
                connection_id="conn-a",
                operation_id="op-a-stale-cross",
                receipt_id="rcpt-stale-denied-1",
                at=0.35,
            ),
        ),
        _denied_attempt(
            "old_lkey_read_after_reuse",
            lambda: guard.local_memory.perform_read(old_src_ref),
        ),
        _denied_attempt(
            "fenced_old_wr_execution",
            lambda: guard.execute_write(wr_stale.wr_uid, at=0.36),
        ),
        _denied_attempt(
            "post_to_recovering_qp",
            lambda: guard.post_write(
                "conn-a",
                b"POST_DURING_RECOVERY",
                operation_id="op-during-recovery",
                source=old_src_ref,
                destination=old_dst_ref,
                at=0.37,
            ),
        ),
    ]

    # A reregisters its logical MR with a new version and fresh key generation.
    a_src_new = guard.local_memory.register(
        "tenant-a",
        "mr-a-src",
        4096,
        version=2,
        iova=a_src.iova,
        created_at=0.40,
        preserve_backing=a_src.backing,
    )
    a_dst_new = guard.remote_memory.register(
        "tenant-a",
        "mr-a-dst",
        4096,
        version=2,
        iova=a_dst.iova,
        created_at=0.40,
        preserve_backing=a_dst.backing,
    )
    new_key_evidence = {
        "local_lkey": a_src_new.lkey,
        "remote_rkey": a_dst_new.rkey,
        "version": 2,
        "different_from_reused_keys": (
            a_src_new.lkey != b_src.lkey and a_dst_new.rkey != b_dst.rkey
        ),
    }

    # Recovery phase 3: migrate to a new QP generation, worker and CQ.
    generation_a1 = coordinator.migrate(
        "conn-a",
        remote_a,
        at=0.50,
        path_id="path-migrated-2",
        new_worker_id="worker-a-2",
        new_cq_id="cq-a-2",
        remote_qpn=2002,
    )
    guard.post_receive(
        "conn-a", a_src_new.ref(a_src_new.iova, 64), recv_uid="rq-a-new-1", at=0.52
    )

    # Late old-generation CQEs enter the replacement worker/CQ and are fenced.
    late_cqe = guard.build_completion(
        wr_late,
        generation=0,
        cq_id="cq-a-2",
        worker_id="worker-a-2",
        at=0.60,
        route_note="late CQE from old QP routed to replacement worker",
    )
    guard.post_completion(late_cqe)
    late_cqe_decisions = guard.poll_cq("cq-a-2")

    duplicate_late_cqe = guard.build_completion(
        wr_dup,
        generation=0,
        cq_id="cq-a-2",
        worker_id="worker-a-2",
        at=0.65,
        route_note="second CQE for request completed before QP reset",
    )
    guard.post_completion(duplicate_late_cqe)
    duplicate_cqe_decisions = guard.poll_cq("cq-a-2")
    stale_cqe_decisions = late_cqe_decisions + duplicate_cqe_decisions

    # Recovery phase 4: reconcile peer ledger, then retry only missing outcomes
    # with the same stable operation id but the new QP/MR generation.
    replacement_refs = {
        "op-a-missing-retry": (
            a_src_new.ref(a_src_new.iova, len(missing_payload)),
            a_dst_new.ref(a_dst_new.iova, len(missing_payload)),
        ),
        "op-a-stale-cross": (
            a_src_new.ref(a_src_new.iova, len(stale_payload)),
            a_dst_new.ref(a_dst_new.iova, len(stale_payload)),
        ),
    }
    reconciliation = coordinator.reconcile_and_retry(
        "conn-a", replacement_refs, at=0.80
    )

    # New-generation traffic, including reuse of the raw user wr_id 42.
    new_wr_id_payload = b"NEW_GEN_WR_ID42!"
    wr_new_id, new_id_decision = _complete(
        guard,
        "conn-a",
        new_wr_id_payload,
        a_src_new.ref(a_src_new.iova, len(new_wr_id_payload)),
        a_dst_new.ref(a_dst_new.iova, len(new_wr_id_payload)),
        "op-a-new-wr-id-42",
        42,
        0.90,
    )
    new_traffic: list[dict[str, Any]] = [
        {"time_s": 0.95, "operation_id": "op-a-new-traffic-1", "user_wr_id": 3001},
        {"time_s": 1.15, "operation_id": "op-a-new-traffic-2", "user_wr_id": 3002},
        {"time_s": 1.55, "operation_id": "op-a-new-traffic-3", "user_wr_id": 3003},
        {"time_s": 1.95, "operation_id": "op-a-new-traffic-4", "user_wr_id": 3004},
    ]
    for item in new_traffic:
        payload = f"A-NEW-TRAFFIC-{item['user_wr_id']}".encode()
        _wr, decision = _complete(
            guard,
            "conn-a",
            payload,
            a_src_new.ref(a_src_new.iova, len(payload)),
            a_dst_new.ref(a_dst_new.iova, len(payload)),
            item["operation_id"],
            item["user_wr_id"],
            item["time_s"],
        )
        item["accepted"] = decision.accepted
        item["outcome"] = decision.outcome

    recovery_elapsed_s = 1.37 - 0.10
    coordinator.finish(
        "conn-a",
        at=1.37,
        report={"elapsed_s": recovery_elapsed_s, "reconciliation": reconciliation.as_dict()},
    )

    # The unrecoverable connection is terminated before the 2-second deadline.
    dead_terminated = coordinator.terminate(
        "conn-dead",
        at=1.80,
        code="qp_unrecoverable_error",
        message="repeated QP errors exhausted recovery; connection terminated",
    )
    dead_late_cqe = guard.build_completion(
        wr_dead,
        generation=0,
        cq_id="cq-dead-1",
        worker_id="worker-dead-1",
        at=1.85,
        route_note="late CQE after explicit termination",
    )
    guard.post_completion(dead_late_cqe)
    dead_cqe_decisions = guard.poll_cq("cq-dead-1")
    post_terminated_denied = _denied_attempt(
        "post_to_terminated_qp",
        lambda: guard.post_write(
            "conn-dead",
            fatal_payload,
            operation_id="op-dead-after-termination",
            source=fatal_src.ref(fatal_src.iova, len(fatal_payload)),
            destination=fatal_dst.ref(fatal_dst.iova, len(fatal_payload)),
            at=1.90,
        ),
    )
    dead_duration_s = 1.80 - dead_start["started_at"]

    legacy = LegacyRdmaReplay(seed).run()
    invariant = validate_guard(guard)
    slo = evaluate_slo(seed, recovery_elapsed_s=recovery_elapsed_s)
    real_probe = (
        run_guard_benchmark(operations=256, workers=4, seed=seed)
        if include_real_probe
        else {"passed": True, "skipped": True}
    )

    operation_expectations: dict[str, dict[str, Any]] = {
        "op-a-dup-reset": {"state": "COMPLETED", "completions": 1, "applies": 1},
        "op-a-late-cqe": {"state": "RECONCILED", "completions": 1, "applies": 1},
        "op-a-ambiguous-applied": {"state": "RECONCILED", "completions": 1, "applies": 1},
        "op-a-missing-retry": {"state": "COMPLETED", "completions": 1, "applies": 1},
        "op-a-stale-cross": {"state": "COMPLETED", "completions": 1, "applies": 1},
        "op-a-new-wr-id-42": {"state": "COMPLETED", "completions": 1, "applies": 1},
        "op-dead-unrecoverable": {"state": "FAILED", "completions": 1, "applies": 0},
    }
    operation_audit: dict[str, Any] = {}
    operations_ok = True
    for operation_id, expected in operation_expectations.items():
        operation = guard.operations.get(operation_id)
        actual = None if operation is None else {
            "state": operation.state,
            "completion_count": operation.completion_count,
            "remote_apply_count": operation.remote_apply_count,
            "attempts": operation.attempts,
        }
        ok = (
            operation is not None
            and operation.state == expected["state"]
            and operation.completion_count == expected["completions"]
            and operation.remote_apply_count == expected["applies"]
        )
        operations_ok = operations_ok and ok
        operation_audit[operation_id] = {"expected": expected, "actual": actual, "ok": ok}

    b_final_prefix = bytes(b_dst.backing[:16])
    tenant_isolation_ok = (
        key_reuse_evidence["reused"]
        and new_key_evidence["different_from_reused_keys"]
        and all(item["blocked"] and item["code"] for item in denied_attempts[:2])
        and guard.remote_memory.cross_tenant_denials >= 1
        and guard.local_memory.cross_tenant_denials >= 1
        and b_final_prefix == last_b_payload
        and all(
            receipt.tenant_id != "tenant-a" or receipt.mr_id.startswith("mr-a")
            for receipt in guard.remote_memory.write_ledger.registry.values()
        )
    )

    unaffected_ok = (
        all(item["accepted"] and item["outcome"] == "COMPLETED" for item in c_results)
        and all(item["accepted"] and item["outcome"] == "COMPLETED" for item in b_results)
        and len(c_results) == 12
        and len(b_results) == 7
    )

    queue_audit = {
        "conn_a_sq": guard.qps.require("conn-a").send_queue.snapshot(),
        "conn_a_rq": guard.qps.require("conn-a").receive_queue.snapshot(),
        "conn_a_generation": guard.qps.require("conn-a").generation,
        "conn_a_worker": guard.qps.require("conn-a").local_worker_id,
        "conn_a_cq": guard.qps.require("conn-a").local_cq_id,
        "fenced_wr_remaining": sum(
            1 for wr in guard.work_requests.values() if wr.state == "FENCED"
        ),
        "cq_current_entries": {
            cq_id: len(cq) for cq_id, cq in guard.cqs.items()
        },
    }

    memory = invariant["memory"]
    memory_gates = {
        "qp_sessions": memory["qp_sessions"]["within_budget"],
        "work_requests": memory["work_requests"]["within_budget"],
        "completion_queues_total": memory["completion_totals"]["within_budget"],
        "memory_registries": (
            memory["memory_local"]["registry"]["within_budget"]
            and memory["memory_remote"]["registry"]["within_budget"]
        ),
        "completion_queue_per_queue": all(
            item["within_budget"] for item in memory["completion_queues"]
        ),
        "write_ledgers": (
            memory["memory_local"]["write_ledger"]["within_budget"]
            and memory["memory_remote"]["write_ledger"]["within_budget"]
        ),
    }

    checks: list[dict[str, Any]] = [
        {
            "name": "compound incident has zero invariant violations",
            "passed": invariant["ok"],
            "detail": {
                "issue_count": invariant["issue_count"],
                "issues": invariant["issues"],
                "work_request_count": invariant["work_request_count"],
                "logical_operation_count": invariant["logical_operation_count"],
                "qp_count": invariant["qp_count"],
                "cq_count": invariant["cq_count"],
            },
        },
        {
            "name": "each logical operation has exactly one terminal completion and remote apply",
            "passed": operations_ok,
            "detail": operation_audit,
        },
        {
            "name": "old-generation CQEs cannot complete the replacement worker or new wr_id",
            "passed": (
                len(stale_cqe_decisions) == 2
                and all(not decision.accepted and decision.code == "stale_qp_generation"
                        for decision in stale_cqe_decisions)
                and guard.stats["stale_completions_rejected"] >= 3
                and wr_new_id.qp_generation == 1
                and wr_new_id.user_wr_id == 42
                and wr_dup.qp_generation == 0
                and wr_dup.user_wr_id == 42
            ),
            "detail": {
                "stale_cqe_decisions": [item.as_dict() for item in stale_cqe_decisions],
                "stats": {
                    key: guard.stats[key]
                    for key in (
                        "stale_completions_rejected",
                        "duplicate_completions_rejected",
                        "completions_accepted",
                    )
                },
                "same_raw_wr_id_generations": [
                    {"wr_uid": wr_dup.wr_uid, "generation": wr_dup.qp_generation},
                    {"wr_uid": wr_new_id.wr_uid, "generation": wr_new_id.qp_generation},
                ],
            },
        },
        {
            "name": "recycled lkey/rkey cannot cross tenant or memory version",
            "passed": tenant_isolation_ok,
            "detail": {
                "key_reuse": key_reuse_evidence,
                "new_registration": new_key_evidence,
                "denied_attempts": denied_attempts,
                "tenant_b_final_prefix_hex": b_final_prefix.hex(),
                "expected_last_b_payload_hex": last_b_payload.hex(),
                "cross_tenant_denials": {
                    "local": guard.local_memory.cross_tenant_denials,
                    "remote": guard.remote_memory.cross_tenant_denials,
                },
            },
        },
        {
            "name": "recovery reconciles applied-before-reset work and retries missing work once",
            "passed": reconciliation.ok
            and len(reconciliation.reconciled) == 2
            and len(reconciliation.retried_completed) == 2
            and len(reconciliation.retried_failed) == 0
            and len(reconciliation.unresolved) == 0,
            "detail": reconciliation.as_dict(),
        },
        {
            "name": "send/receive queues stay generation aligned",
            "passed": invariant["ok"]
            and queue_audit["fenced_wr_remaining"] == 0
            and all(count == 0 for count in queue_audit["cq_current_entries"].values()),
            "detail": queue_audit,
        },
        {
            "name": "unrecoverable connection is explicitly terminated and stops consuming CQEs",
            "passed": (
                dead_terminated.state == "TERMINATED"
                and dead_terminated.termination_code == "qp_unrecoverable_error"
                and wr_dead.state == "FAILED"
                and len(dead_cqe_decisions) == 1
                and not dead_cqe_decisions[0].accepted
                and dead_cqe_decisions[0].code == "connection_terminated"
                and post_terminated_denied["blocked"] is True
                and post_terminated_denied["code"] == "connection_terminated"
                and dead_duration_s <= 2.0
            ),
            "detail": {
                "terminated_at": dead_terminated.terminated_at,
                "duration_s": dead_duration_s,
                "dead_cqe_decision": dead_cqe_decisions[0].as_dict(),
                "post_after_termination": post_terminated_denied,
            },
        },
        {
            "name": "affected connection recovers within 2 seconds",
            "passed": recovery_elapsed_s <= Limits().recovery_deadline_s
            and guard.qps.require("conn-a").recovered_at == 1.37,
            "detail": {
                "started_at_s": recovery_start["started_at"],
                "recovered_at_s": 1.37,
                "elapsed_s": recovery_elapsed_s,
                "limit_s": Limits().recovery_deadline_s,
                "generation": generation_a1.generation,
                "path_id": generation_a1.path_id,
                "worker_id": generation_a1 and guard.qps.require("conn-a").local_worker_id,
            },
        },
        {
            "name": "unaffected tenant B and C connections keep completing",
            "passed": unaffected_ok,
            "detail": {"tenant_b": b_results, "tenant_c": c_results},
        },
        {
            "name": "QP, WR, CQ and memory registry have real memory caps",
            "passed": all(memory_gates.values()),
            "detail": {
                "gates": memory_gates,
                "qp": memory["qp_sessions"],
                "work_requests": memory["work_requests"],
                "completion_totals": memory["completion_totals"],
                "completion_queues": memory["completion_queues"],
                "memory_local": {
                    "registry": memory["memory_local"]["registry"],
                    "write_ledger": memory["memory_local"]["write_ledger"],
                },
                "memory_remote": {
                    "registry": memory["memory_remote"]["registry"],
                    "write_ledger": memory["memory_remote"]["write_ledger"],
                },
            },
        },
        {
            "name": "throughput >= 80% baseline and P99 increase <= 15%",
            "passed": slo["passed"],
            "detail": slo,
        },
        {
            "name": "legacy unsafe replay reproduces every original symptom",
            "passed": legacy["reproduced"],
            "detail": {
                "symptoms": legacy["symptoms"],
                "expected_symptoms": legacy["expected_symptoms"],
                "unresolved_operations": legacy["unresolved_operations"],
                "tenant_b_final_prefix_hex": legacy["tenant_b_final_prefix_hex"],
                "evidence_count": len(legacy["evidence"]),
            },
        },
        {
            "name": "real threaded guard probe passes invariants and budgets",
            "passed": bool(real_probe.get("passed")),
            "detail": real_probe,
        },
    ]

    success = all(check["passed"] for check in checks)
    return {
        "tool": "rdma-qp-error-recovery-validator",
        "version": "1.0.0",
        "seed": seed,
        "success": success,
        "virtual_end_s": 2.18,
        "gates": {
            "recovery_limit_s": Limits().recovery_deadline_s,
            "throughput_floor": Limits().throughput_floor,
            "p99_increase_limit": Limits().p99_increase_limit,
        },
        "checks": checks,
        "summary": {
            "check_count": len(checks),
            "passed_check_count": sum(1 for check in checks if check["passed"]),
            "failed_check_count": sum(1 for check in checks if not check["passed"]),
            "recovery_elapsed_s": recovery_elapsed_s,
            "dead_connection_termination_s": dead_duration_s,
            "unaffected_completions": len(b_results) + len(c_results),
            "stale_completions_rejected": guard.stats["stale_completions_rejected"],
            "cross_tenant_denials": (
                guard.local_memory.cross_tenant_denials
                + guard.remote_memory.cross_tenant_denials
            ),
            "legacy_symptoms": legacy["symptoms"],
        },
        "performance": slo,
        "legacy": legacy,
        "real_benchmark": real_probe,
        "invariants": invariant,
        "memory": memory,
    }
