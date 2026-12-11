"""Two-phase QP recovery: fence, re-register/migrate, reconcile, retry once."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .guard import SafeRdmaGuard
from .models import MemoryRef, RemoteIdentity, WrState


@dataclass
class RecoveryItem:
    operation_id: str
    outcome: str
    detail: dict[str, Any] = field(default_factory=dict)


@dataclass
class ReconciliationResult:
    connection_id: str
    reconciled: list[RecoveryItem] = field(default_factory=list)
    retried_completed: list[RecoveryItem] = field(default_factory=list)
    retried_failed: list[RecoveryItem] = field(default_factory=list)
    unresolved: list[RecoveryItem] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.unresolved and not self.retried_failed

    def as_dict(self) -> dict[str, Any]:
        return {
            "connection_id": self.connection_id,
            "reconciled": [item.__dict__ for item in self.reconciled],
            "retried_completed": [item.__dict__ for item in self.retried_completed],
            "retried_failed": [item.__dict__ for item in self.retried_failed],
            "unresolved": [item.__dict__ for item in self.unresolved],
            "ok": self.ok,
        }


class RecoveryCoordinator:
    """Orchestrates the safe recovery ordering used by the acceptance scenario."""

    def __init__(self, guard: SafeRdmaGuard) -> None:
        self.guard = guard

    def start(self, connection_id: str, *, reason: str = "link_error", at: float) -> dict[str, Any]:
        return self.guard.begin_recovery(connection_id, reason=reason, at=at)

    def migrate(
        self,
        connection_id: str,
        remote_identity: RemoteIdentity,
        *,
        at: float,
        path_id: str = "path-migrated",
        new_worker_id: str | None = None,
        new_cq_id: str | None = None,
        remote_qpn: int | None = None,
    ) -> Any:
        return self.guard.rebuild_qp(
            connection_id,
            remote_identity,
            path_id=path_id,
            at=at,
            new_worker_id=new_worker_id,
            new_cq_id=new_cq_id,
            remote_qpn=remote_qpn,
        )

    def reconcile_and_retry(
        self,
        connection_id: str,
        replacement_refs: dict[str, tuple[MemoryRef, MemoryRef]],
        *,
        at: float,
        execute_retries: bool = True,
    ) -> ReconciliationResult:
        result = ReconciliationResult(connection_id=connection_id)
        pending_operations = [
            operation
            for operation in self.guard.operations.values()
            if operation.connection_id == connection_id
            and operation.state not in {
                WrState.COMPLETED.value,
                WrState.FAILED.value,
                WrState.RECONCILED.value,
            }
        ]
        for operation in pending_operations:
            receipt = self.guard.reconcile_operation(
                connection_id, operation.operation_id, at=at
            )
            if receipt is not None:
                result.reconciled.append(
                    RecoveryItem(
                        operation_id=operation.operation_id,
                        outcome="reconciled_from_peer_ledger",
                        detail={
                            "receipt_id": receipt.receipt_id,
                            "version": receipt.version,
                            "digest": receipt.digest,
                        },
                    )
                )
                continue

            refs = replacement_refs.get(operation.operation_id)
            if refs is None:
                self.guard.fail_work_request(
                    operation.latest_wr_uid or "",
                    "recovery_replacement_missing",
                    "no new-generation memory binding was supplied",
                    at=at,
                    source="recovery_coordinator",
                )
                result.unresolved.append(
                    RecoveryItem(
                        operation_id=operation.operation_id,
                        outcome="failed_without_replacement",
                    )
                )
                continue

            source_ref, destination_ref = refs
            retry_wr = self.guard.retry_operation(
                connection_id,
                operation.operation_id,
                source=source_ref,
                destination=destination_ref,
                at=at,
            )
            if not execute_retries:
                result.retried_completed.append(
                    RecoveryItem(
                        operation_id=operation.operation_id,
                        outcome="retry_posted",
                        detail={"wr_uid": retry_wr.wr_uid, "generation": retry_wr.qp_generation},
                    )
                )
                continue
            decision = self.guard.complete_write_trip(retry_wr.wr_uid, at=at)
            if decision.accepted and decision.outcome == WrState.COMPLETED.value:
                result.retried_completed.append(
                    RecoveryItem(
                        operation_id=operation.operation_id,
                        outcome="retried_completed_once",
                        detail={
                            "wr_uid": retry_wr.wr_uid,
                            "generation": retry_wr.qp_generation,
                            "cqe_id": decision.details.get("cqe_id"),
                        },
                    )
                )
            else:
                result.retried_failed.append(
                    RecoveryItem(
                        operation_id=operation.operation_id,
                        outcome=decision.code or "retry_failed",
                        detail={"wr_uid": retry_wr.wr_uid, "decision": decision.as_dict()},
                    )
                )
        return result

    def finish(self, connection_id: str, *, at: float, report: dict[str, Any] | None = None) -> Any:
        return self.guard.finish_recovery(connection_id, at=at, report=report)

    def terminate(self, connection_id: str, *, at: float, code: str, message: str) -> Any:
        return self.guard.terminate_connection(
            connection_id, code=code, message=message, at=at
        )
