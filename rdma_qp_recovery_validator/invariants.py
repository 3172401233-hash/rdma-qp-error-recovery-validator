"""Static and runtime invariant checks for a completed validation run."""

from __future__ import annotations

from typing import Any

from .guard import SafeRdmaGuard
from .models import ErrorCode, TERMINAL_WR_STATES, WrState


def validate_guard(guard: SafeRdmaGuard) -> dict[str, Any]:
    issues: list[dict[str, str]] = []
    seen_completion_ids: set[str] = set()
    logical_counts: dict[str, dict[str, int]] = {}

    for wr in guard.work_requests.values():
        session = guard.qps.get(wr.connection_id)
        if wr.completion_id:
            if wr.completion_id in seen_completion_ids:
                issues.append({
                    "code": ErrorCode.DUPLICATE_COMPLETION,
                    "message": f"completion id {wr.completion_id} accepted by two WRs",
                    "wr_uid": wr.wr_uid,
                })
            seen_completion_ids.add(wr.completion_id)

        if wr.state == WrState.FENCED.value:
            issues.append({
                "code": ErrorCode.QUEUE_MISALIGNED,
                "message": f"WR {wr.wr_uid} remains fenced after reconciliation",
                "connection_id": wr.connection_id,
                "wr_uid": wr.wr_uid,
            })

        if (
            wr.state == WrState.COMPLETED.value
            and wr.completion_source == "cqe"
            and session is not None
            and session.recovery_started_at is not None
            and wr.qp_generation < session.generation
            and wr.completed_at is not None
            and wr.completed_at > session.recovery_started_at + 1e-9
        ):
            issues.append({
                "code": ErrorCode.STALE_COMPLETION,
                "message": "old-generation CQE completed a WR after recovery fence",
                "connection_id": wr.connection_id,
                "wr_uid": wr.wr_uid,
            })

        if wr.state in {WrState.COMPLETED.value, WrState.RECONCILED.value} and wr.operation_id:
            counts = logical_counts.setdefault(wr.operation_id, {"terminal_wrs": 0})
            counts["terminal_wrs"] += 1

    for operation in guard.operations.values():
        if operation.completion_count > 1:
            issues.append({
                "code": ErrorCode.DUPLICATE_COMPLETION,
                "message": (
                    f"logical operation {operation.operation_id} has "
                    f"{operation.completion_count} completions"
                ),
                "connection_id": operation.connection_id,
            })
        if operation.remote_apply_count > 1:
            issues.append({
                "code": ErrorCode.DUPLICATE_WRITE,
                "message": (
                    f"logical operation {operation.operation_id} applied "
                    f"{operation.remote_apply_count} times remotely"
                ),
                "connection_id": operation.connection_id,
            })

    for session in guard.qps.values():
        issues.extend(
            {
                "code": ErrorCode.QUEUE_MISALIGNED,
                "message": issue,
                "connection_id": session.connection_id,
            }
            for issue in session.send_queue.alignment_issues(session.generation)
        )
        issues.extend(
            {
                "code": ErrorCode.QUEUE_MISALIGNED,
                "message": issue,
                "connection_id": session.connection_id,
            }
            for issue in session.receive_queue.alignment_issues(session.generation)
        )
        for cq_id in (session.local_cq_id,):
            cq = guard.cqs.get(cq_id)
            if cq is not None and len(cq) != 0:
                issues.append({
                    "code": ErrorCode.CQ_OVERFLOW,
                    "message": f"CQ {cq_id} still has {len(cq)} unprocessed CQEs",
                    "connection_id": session.connection_id,
                })

    budget = guard.memory_report()
    budget_checks = [
        ("qp_sessions", budget["qp_sessions"]),
        ("work_requests", budget["work_requests"]),
        ("logical_operations", budget["logical_operations"]),
        ("completion_totals", budget["completion_totals"]),
        ("local_memory_registry", budget["memory_local"]["registry"]),
        ("remote_memory_registry", budget["memory_remote"]["registry"]),
        ("local_write_ledger", budget["memory_local"]["write_ledger"]),
        ("remote_write_ledger", budget["memory_remote"]["write_ledger"]),
        ("audit_events", budget["audit_events"]),
        ("quarantine", budget["quarantine"]),
    ]
    for name, snapshot in budget_checks:
        if not snapshot.get("within_budget", True):
            issues.append({
                "code": ErrorCode.RESOURCE_LIMIT,
                "message": f"{name} exceeds configured memory cap",
                "details": {key: value for key, value in snapshot.items() if isinstance(value, (int, bool))},
            })
    for cq_snapshot in budget["completion_queues"]:
        if not cq_snapshot["within_budget"]:
            issues.append({
                "code": ErrorCode.CQ_OVERFLOW,
                "message": f"CQ {cq_snapshot['cq_id']} exceeds its cap",
            })

    return {
        "ok": not issues,
        "issue_count": len(issues),
        "issues": issues,
        "accepted_completion_ids": len(seen_completion_ids),
        "logical_operation_count": len(guard.operations),
        "work_request_count": len(guard.work_requests),
        "qp_count": len(guard.qps),
        "cq_count": len(guard.cqs),
        "stats": dict(guard.stats),
        "memory": budget,
    }
