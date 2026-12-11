"""Thread-safe generation-fenced RDMA QP recovery guard."""

from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import Any

from .bounded import BoundedRegistry, BoundedRing
from .clock import Clock, VirtualClock
from .memory import MemoryRegistry, WriteDedupLedger, payload_digest
from .models import (
    AuditEvent,
    Completion,
    CqeStatus,
    ConnectionStateError,
    ErrorCode,
    Limits,
    LogicalOperation,
    MemoryRef,
    QpGeneration,
    QpState,
    RdmaValidatorError,
    TERMINAL_WR_STATES,
    WorkRequest,
    WrState,
)
from .queues import CompletionQueue, CompletionQueueOverflow, ConnectionSession


@dataclass
class CompletionDecision:
    accepted: bool
    outcome: str | None
    code: str | None
    wr_uid: str
    details: dict[str, Any]

    def as_dict(self) -> dict[str, Any]:
        return {
            "accepted": self.accepted,
            "outcome": self.outcome,
            "code": self.code,
            "wr_uid": self.wr_uid,
            "details": self.details,
        }


class SafeRdmaGuard:
    """Owns QP generations, WR/CQ correlation, MR bindings and audit state."""

    def __init__(self, limits: Limits | None = None, clock: Clock | None = None) -> None:
        self.limits = limits or Limits()
        self.clock = clock or VirtualClock()
        self.lock = threading.RLock()
        self.local_memory = MemoryRegistry("local", self.limits)
        self.remote_memory = MemoryRegistry("remote", self.limits)
        self.qps = BoundedRegistry(
            "qp_sessions",
            self.limits.qp_max_entries,
            self.limits.qp_max_bytes,
            size_fn=ConnectionSession.memory_size,
        )
        self.work_requests = BoundedRegistry(
            "work_requests",
            self.limits.work_request_max_entries,
            self.limits.work_request_max_bytes,
            size_fn=WorkRequest.memory_size,
        )
        self.operations = BoundedRegistry(
            "logical_operations",
            self.limits.work_request_max_entries,
            max(1, self.limits.work_request_max_bytes // 2),
            size_fn=LogicalOperation.memory_size,
        )
        self.cqs: dict[str, CompletionQueue] = {}
        self.workers: dict[str, dict[str, Any]] = {}
        self.quarantine = BoundedRing(
            "completion_quarantine",
            self.limits.quarantine_max_entries,
            max_bytes=4 * 1024 * 1024,
            size_fn=Completion.memory_size,
        )
        self.events = BoundedRing(
            "audit_events",
            self.limits.audit_log_max_entries,
            max_bytes=8 * 1024 * 1024,
            size_fn=AuditEvent.memory_size,
        )
        self._counters: dict[str, int] = {}
        self.qpn_counter = 1000
        self.stats: dict[str, int] = {
            "work_requests_posted": 0,
            "completions_accepted": 0,
            "error_completions_accepted": 0,
            "stale_completions_rejected": 0,
            "duplicate_completions_rejected": 0,
            "unknown_completions_quarantined": 0,
            "memory_access_denied": 0,
            "cross_tenant_memory_denied": 0,
            "recoveries_started": 0,
            "qps_rebuilt": 0,
            "connections_terminated": 0,
            "operations_reconciled": 0,
            "retries_posted": 0,
            "cq_overflows": 0,
        }

    def _next_id(self, prefix: str) -> str:
        self._counters[prefix] = self._counters.get(prefix, 0) + 1
        return f"{prefix}-{self._counters[prefix]:06d}"

    def now(self, at: float | None = None) -> float:
        return float(self.clock.now() if at is None else at)

    def memory_for(self, endpoint: str) -> MemoryRegistry:
        if endpoint == "local":
            return self.local_memory
        if endpoint == "remote":
            return self.remote_memory
        raise KeyError(f"unknown memory endpoint {endpoint!r}")

    def _record_event(
        self,
        kind: str,
        code: str,
        message: str,
        *,
        at: float | None = None,
        connection_id: str | None = None,
        qp_generation: int | None = None,
        details: dict[str, Any] | None = None,
    ) -> AuditEvent:
        event = AuditEvent(
            timestamp=self.now(at),
            kind=kind,
            code=code,
            message=message,
            connection_id=connection_id,
            qp_generation=qp_generation,
            details=details or {},
        )
        self.events.add(event)
        return event

    def audit(
        self,
        kind: str,
        code: str,
        message: str,
        **kwargs: Any,
    ) -> AuditEvent:
        with self.lock:
            return self._record_event(kind, code, message, **kwargs)

    def add_worker(self, worker_id: str, node_id: str = "node-a") -> dict[str, Any]:
        with self.lock:
            if worker_id in self.workers:
                return self.workers[worker_id]
            worker = {"worker_id": worker_id, "node_id": node_id, "cq_ids": []}
            self.workers[worker_id] = worker
            self._record_event("worker_created", "worker_created", f"worker {worker_id} ready")
            return worker

    def create_cq(self, cq_id: str, worker_id: str) -> dict[str, Any]:
        with self.lock:
            if cq_id in self.cqs:
                raise KeyError(f"CQ {cq_id} already exists")
            if worker_id not in self.workers:
                self.add_worker(worker_id)
            cq = CompletionQueue(cq_id, worker_id, self.limits)
            self.cqs[cq_id] = cq
            self.workers[worker_id]["cq_ids"].append(cq_id)
            self._record_event(
                "cq_created",
                "cq_created",
                f"CQ {cq_id} attached to worker {worker_id}",
                details=cq.snapshot(),
            )
            return cq.snapshot()

    def create_connection(
        self,
        connection_id: str,
        *,
        tenant_id: str,
        local_node_id: str,
        local_worker_id: str,
        local_cq_id: str,
        remote_identity: Any,
        qp_id: str | None = None,
        local_qpn: int | None = None,
        remote_qpn: int | None = None,
        path_id: str = "path-0",
        at: float | None = None,
    ) -> ConnectionSession:
        with self.lock:
            if connection_id in self.qps:
                raise KeyError(f"connection {connection_id} already exists")
            self.add_worker(local_worker_id, local_node_id)
            if local_cq_id not in self.cqs:
                self.create_cq(local_cq_id, local_worker_id)
            qp_identifier = qp_id or f"qp-{connection_id}"
            qpn = local_qpn if local_qpn is not None else self.qpn_counter
            self.qpn_counter = max(self.qpn_counter, qpn + 1)
            timestamp = self.now(at)
            session = ConnectionSession(
                connection_id=connection_id,
                tenant_id=tenant_id,
                local_node_id=local_node_id,
                local_worker_id=local_worker_id,
                local_cq_id=local_cq_id,
                remote_identity=remote_identity,
                qp_id=qp_identifier,
                local_qpn=qpn,
                remote_qpn=remote_qpn,
                path_id=path_id,
                state=QpState.RTS.value,
                generation=0,
                created_at=timestamp,
            )
            session.generations.append(
                QpGeneration(
                    connection_id=connection_id,
                    qp_id=qp_identifier,
                    generation=0,
                    local_qpn=qpn,
                    remote_qpn=remote_qpn if remote_qpn is not None else 0,
                    path_id=path_id,
                    remote=remote_identity,
                    started_at=timestamp,
                )
            )
            self.qps.add(connection_id, session)
            self._record_event(
                "connection_created",
                "qp_rts",
                f"connection {connection_id} QP {qp_identifier} generation 0 is RTS",
                at=timestamp,
                connection_id=connection_id,
                qp_generation=0,
                details={"local_qpn": qpn, "remote_identity": remote_identity.fingerprint()},
            )
            return session

    def post_write(
        self,
        connection_id: str,
        payload: bytes,
        *,
        operation_id: str | None = None,
        user_wr_id: int = 0,
        source: MemoryRef | None = None,
        destination: MemoryRef | None = None,
        attempt: int | None = None,
        at: float | None = None,
    ) -> WorkRequest:
        if source is None or destination is None:
            raise ValueError("write requires immutable source and destination MemoryRef")
        payload_bytes = bytes(payload)
        if len(payload_bytes) != destination.length or len(payload_bytes) != source.length:
            raise ValueError("payload length must match both bound intervals")
        digest = payload_digest(payload_bytes)
        with self.lock:
            try:
                session = self.qps.require(connection_id)
            except KeyError as exc:
                raise ConnectionStateError(
                    f"unknown connection {connection_id}", code=ErrorCode.UNKNOWN_QP
                ) from exc
            if session.state == QpState.TERMINATED.value:
                raise ConnectionStateError(
                    f"connection {connection_id} is terminated",
                    code=ErrorCode.CONNECTION_TERMINATED,
                )
            if session.state != QpState.RTS.value:
                raise ConnectionStateError(
                    f"connection {connection_id} is {session.state}; new WR cannot be posted",
                    code=ErrorCode.CONNECTION_NOT_ACTIVE,
                )
            source_reg = self.memory_for(source.endpoint).validate_ref(
                source, "read", "lkey"
            )
            destination_reg = self.memory_for(destination.endpoint).validate_ref(
                destination, "write", "rkey"
            )
            timestamp = self.now(at)
            wr_uid = self._next_id("wr")
            operation_identifier = operation_id or f"op-{wr_uid}"
            existing_op = self.operations.get(operation_identifier)
            attempt_number = attempt if attempt is not None else (
                1 if existing_op is None else existing_op.attempts + 1
            )
            wr = WorkRequest(
                wr_uid=wr_uid,
                operation_id=operation_identifier,
                user_wr_id=int(user_wr_id),
                opcode="WRITE",
                connection_id=connection_id,
                qp_id=session.qp_id,
                qp_generation=session.generation,
                sequence=0,
                worker_id=session.local_worker_id,
                cq_id=session.local_cq_id,
                source=source,
                destination=destination,
                payload=payload_bytes,
                posted_at=timestamp,
                attempt=attempt_number,
                digest=digest,
            )
            self.work_requests.add(wr_uid, wr)
            if existing_op is None:
                operation = LogicalOperation(
                    operation_id=operation_identifier,
                    connection_id=connection_id,
                    opcode="WRITE",
                    digest=digest,
                    attempts=attempt_number,
                    first_wr_uid=wr_uid,
                    latest_wr_uid=wr_uid,
                    state=WrState.POSTED.value,
                )
                try:
                    self.operations.add(operation_identifier, operation)
                except Exception:
                    self.work_requests.discard(wr_uid)
                    raise
            else:
                if existing_op.digest != digest:
                    self.work_requests.discard(wr_uid)
                    raise RdmaValidatorError(
                        "retry changes operation payload",
                        code=ErrorCode.IDEMPOTENCY_CONFLICT,
                    )
                existing_op.attempts = attempt_number
                existing_op.latest_wr_uid = wr_uid
                if existing_op.state in TERMINAL_WR_STATES:
                    existing_op.state = WrState.RETRYING.value

            session.send_queue.add(wr)
            session.send_queue.update_state(wr)
            self.memory_for(source.endpoint).add_reference(source_reg)
            self.memory_for(destination.endpoint).add_reference(destination_reg)
            self.stats["work_requests_posted"] += 1
            if attempt_number > 1:
                self.stats["retries_posted"] += 1
            self._record_event(
                "wr_posted",
                "wr_posted",
                f"WR {wr_uid} op {operation_identifier} seq {wr.sequence} "
                f"bound to QP gen {session.generation}",
                at=timestamp,
                connection_id=connection_id,
                qp_generation=session.generation,
                details={
                    "wr_uid": wr_uid,
                    "operation_id": operation_identifier,
                    "user_wr_id": wr.user_wr_id,
                    "sequence": wr.sequence,
                    "attempt": attempt_number,
                    "source_binding": source.binding_tuple(),
                    "destination_binding": destination.binding_tuple(),
                },
            )
            return wr

    def execute_write(
        self,
        wr_uid: str,
        *,
        at: float | None = None,
        receipt_id: str | None = None,
    ) -> tuple[Any, bool]:
        with self.lock:
            wr = self.work_requests.require(wr_uid)
            session = self.qps.get(wr.connection_id)
            if session is None:
                raise ConnectionStateError(
                    "WR has no connection session", code=ErrorCode.UNKNOWN_QP
                )
            if wr.is_terminal:
                return None, False
            if wr.qp_generation != session.generation:
                raise RdmaValidatorError(
                    "refusing to execute WR bound to an old QP generation",
                    code=ErrorCode.STALE_QP_GENERATION,
                    details={"wr_generation": wr.qp_generation, "current": session.generation},
                )
            if wr.state == WrState.FENCED.value:
                raise RdmaValidatorError(
                    "WR is fenced and cannot be executed",
                    code=ErrorCode.STALE_QP_GENERATION,
                )
            wr.state = WrState.IN_FLIGHT.value
            timestamp = self.now(at)
            try:
                receipt, duplicate = self.remote_memory.perform_write(
                    wr.destination,
                    wr.payload,
                    connection_id=wr.connection_id,
                    operation_id=wr.operation_id,
                    receipt_id=receipt_id or self._next_id("rcpt"),
                    at=timestamp,
                )
            except Exception as exc:
                self.stats["memory_access_denied"] += 1
                if getattr(exc, "code", "") == ErrorCode.RKEY_REUSED_CROSS_TENANT:
                    self.stats["cross_tenant_memory_denied"] += 1
                self._record_event(
                    "memory_access_denied",
                    getattr(exc, "code", ErrorCode.MR_RANGE_VIOLATION),
                    str(exc),
                    at=timestamp,
                    connection_id=wr.connection_id,
                    qp_generation=wr.qp_generation,
                    details={"wr_uid": wr_uid, "operation_id": wr.operation_id},
                )
                raise
            wr.receipt_id = receipt.receipt_id
            self._record_event(
                "rdma_write_applied",
                "write_applied",
                f"WR {wr_uid} wrote {receipt.length} bytes to "
                f"{receipt.tenant_id}/{receipt.mr_id} v{receipt.version}",
                at=timestamp,
                connection_id=wr.connection_id,
                qp_generation=wr.qp_generation,
                details={
                    "receipt_id": receipt.receipt_id,
                    "operation_id": wr.operation_id,
                    "duplicate_replay": duplicate,
                    "digest": receipt.digest,
                },
            )
            return receipt, duplicate

    def build_completion(
        self,
        wr: WorkRequest,
        *,
        status: str | CqeStatus = CqeStatus.SUCCESS.value,
        at: float | None = None,
        cqe_id: str | None = None,
        generation: int | None = None,
        cq_id: str | None = None,
        worker_id: str | None = None,
        error_code: str | None = None,
        route_note: str | None = None,
    ) -> Completion:
        session = self.qps.get(wr.connection_id)
        status_value = status.value if isinstance(status, CqeStatus) else str(status)
        return Completion(
            cqe_id=cqe_id or self._next_id("cqe"),
            wr_uid=wr.wr_uid,
            user_wr_id=wr.user_wr_id,
            connection_id=wr.connection_id,
            qp_id=wr.qp_id,
            qp_generation=wr.qp_generation if generation is None else generation,
            local_qpn=session.local_qpn if session else 0,
            remote_qpn=session.remote_qpn if session else None,
            worker_id=worker_id or wr.worker_id,
            cq_id=cq_id or wr.cq_id,
            opcode=wr.opcode,
            status=status_value,
            timestamp=self.now(at),
            error_code=error_code,
            payload_digest=wr.digest,
            route_note=route_note,
        )

    def post_completion(self, completion: Completion) -> Completion:
        with self.lock:
            cq = self.cqs.get(completion.cq_id)
            if cq is None:
                raise KeyError(f"CQ {completion.cq_id} does not exist")
            try:
                cq.push(completion)
            except CompletionQueueOverflow:
                self.stats["cq_overflows"] += 1
                self._record_event(
                    "cq_overflow",
                    ErrorCode.CQ_OVERFLOW,
                    f"CQ {completion.cq_id} rejected CQE {completion.cqe_id}",
                    connection_id=completion.connection_id,
                    qp_generation=completion.qp_generation,
                )
                raise
            return completion

    def complete_write_trip(
        self,
        wr_uid: str,
        *,
        at: float | None = None,
        cq_id: str | None = None,
        worker_id: str | None = None,
    ) -> CompletionDecision:
        """Execute a write, create its success CQE and immediately poll it."""
        with self.lock:
            wr = self.work_requests.require(wr_uid)
            receipt, _duplicate = self.execute_write(wr_uid, at=at)
            completion = self.build_completion(
                wr,
                at=at,
                cq_id=cq_id or wr.cq_id,
                worker_id=worker_id or wr.worker_id,
            )
            self.post_completion(completion)
            cq_identifier = cq_id or wr.cq_id
            decisions = self.poll_cq(cq_identifier, max_count=1)
            return decisions[0] if decisions else CompletionDecision(
                False, None, ErrorCode.STALE_COMPLETION, wr_uid, {}
            )

    def poll_cq(self, cq_id: str, max_count: int | None = None) -> list[CompletionDecision]:
        with self.lock:
            cq = self.cqs.get(cq_id)
            if cq is None:
                raise KeyError(f"CQ {cq_id} does not exist")
            decisions: list[CompletionDecision] = []
            while max_count is None or len(decisions) < max_count:
                completion = cq.poll()
                if completion is None:
                    break
                decisions.append(self.handle_completion(completion))
            return decisions

    def _release_wr_refs(self, wr: WorkRequest) -> None:
        for ref in (wr.source, wr.destination):
            if ref is None:
                continue
            registry = self.memory_for(ref.endpoint)
            registration = registry.table.get(MemoryRegistry.storage_key(ref.tenant_id, ref.mr_id))
            if registration is not None and registration.version == ref.version:
                registry.release_reference(registration)

    def _mark_operation_terminal(
        self,
        wr: WorkRequest,
        state: str,
        *,
        at: float,
        source: str,
        error_code: str | None = None,
        increment_completion: bool = True,
    ) -> LogicalOperation | None:
        operation = self.operations.get(wr.operation_id)
        if operation is None:
            return None
        if increment_completion and operation.state not in TERMINAL_WR_STATES:
            operation.completion_count += 1
        operation.state = state
        operation.terminal_at = at
        operation.completion_source = source
        operation.error_code = error_code
        if wr.receipt_id:
            receipt = self.remote_memory.write_ledger.registry.get(
                WriteDedupLedger.key(wr.connection_id, wr.operation_id)
            )
            if receipt is not None:
                operation.remote_apply_count = 1
        return operation

    def handle_completion(self, completion: Completion) -> CompletionDecision:
        with self.lock:
            wr = self.work_requests.get(completion.wr_uid)
            if wr is None:
                self.quarantine.add(completion)
                self.stats["unknown_completions_quarantined"] += 1
                self._record_event(
                    "completion_quarantined",
                    ErrorCode.UNKNOWN_WORK_REQUEST,
                    f"CQE {completion.cqe_id} has no WR {completion.wr_uid}",
                    connection_id=completion.connection_id,
                    qp_generation=completion.qp_generation,
                )
                return CompletionDecision(
                    False, None, ErrorCode.UNKNOWN_WORK_REQUEST, completion.wr_uid,
                    {"cqe_id": completion.cqe_id, "quarantined": True},
                )

            session = self.qps.get(wr.connection_id)
            current_generation = session.generation if session else wr.qp_generation
            if (
                completion.qp_generation != wr.qp_generation
                or completion.qp_generation != current_generation
            ):
                self.quarantine.add(completion)
                self.stats["stale_completions_rejected"] += 1
                self._record_event(
                    "stale_completion_rejected",
                    ErrorCode.STALE_QP_GENERATION,
                    "old-generation CQE is fenced and cannot complete current WR",
                    at=completion.timestamp,
                    connection_id=wr.connection_id,
                    qp_generation=completion.qp_generation,
                    details={
                        "cqe_id": completion.cqe_id,
                        "wr_uid": wr.wr_uid,
                        "wr_generation": wr.qp_generation,
                        "current_generation": current_generation,
                        "routed_cq": completion.cq_id,
                        "route_note": completion.route_note,
                    },
                )
                return CompletionDecision(
                    False,
                    None,
                    ErrorCode.STALE_QP_GENERATION,
                    wr.wr_uid,
                    {
                        "cqe_id": completion.cqe_id,
                        "quarantined": True,
                        "wr_generation": wr.qp_generation,
                        "current_generation": current_generation,
                    },
                )

            if session is not None and session.state == QpState.TERMINATED.value:
                self.quarantine.add(completion)
                self.stats["stale_completions_rejected"] += 1
                self._record_event(
                    "completion_rejected_terminated",
                    ErrorCode.CONNECTION_TERMINATED,
                    "terminated connection does not consume further CQEs",
                    at=completion.timestamp,
                    connection_id=wr.connection_id,
                    qp_generation=completion.qp_generation,
                )
                return CompletionDecision(
                    False,
                    None,
                    ErrorCode.CONNECTION_TERMINATED,
                    wr.wr_uid,
                    {"cqe_id": completion.cqe_id, "quarantined": True},
                )

            if wr.is_terminal:
                self.quarantine.add(completion)
                self.stats["duplicate_completions_rejected"] += 1
                self._record_event(
                    "duplicate_completion_rejected",
                    ErrorCode.DUPLICATE_COMPLETION,
                    f"WR {wr.wr_uid} already terminal as {wr.state}",
                    at=completion.timestamp,
                    connection_id=wr.connection_id,
                    qp_generation=completion.qp_generation,
                    details={"first_cqe": wr.completion_id, "duplicate_cqe": completion.cqe_id},
                )
                return CompletionDecision(
                    False,
                    wr.state,
                    ErrorCode.DUPLICATE_COMPLETION,
                    wr.wr_uid,
                    {"cqe_id": completion.cqe_id, "quarantined": True},
                )

            if completion.status == CqeStatus.ERROR.value:
                wr.state = WrState.FAILED.value
                wr.completed_at = completion.timestamp
                wr.error_code = completion.error_code or "completion_error"
                wr.completion_id = completion.cqe_id
                wr.completion_source = "cqe_error"
                if session is not None:
                    session.send_queue.update_state(wr)
                self._mark_operation_terminal(
                    wr,
                    WrState.FAILED.value,
                    at=completion.timestamp,
                    source="cqe_error",
                    error_code=wr.error_code,
                )
                self._release_wr_refs(wr)
                self.stats["error_completions_accepted"] += 1
                self._record_event(
                    "error_completion_accepted",
                    wr.error_code,
                    f"WR {wr.wr_uid} failed explicitly",
                    at=completion.timestamp,
                    connection_id=wr.connection_id,
                    qp_generation=completion.qp_generation,
                )
                return CompletionDecision(
                    True, WrState.FAILED.value, wr.error_code, wr.wr_uid,
                    {"cqe_id": completion.cqe_id},
                )

            wr.state = WrState.COMPLETED.value
            wr.completed_at = completion.timestamp
            wr.completion_id = completion.cqe_id
            wr.completion_source = "cqe"
            if session is not None:
                session.send_queue.mark_completed(wr.sequence)
            operation = self._mark_operation_terminal(
                wr,
                WrState.COMPLETED.value,
                at=completion.timestamp,
                source="cqe",
            )
            if operation is not None and wr.receipt_id is None:
                receipt = self.remote_memory.write_ledger.has_operation(
                    wr.connection_id, wr.operation_id
                )
                if receipt is not None:
                    wr.receipt_id = receipt.receipt_id
                    operation.remote_apply_count = 1
            self._release_wr_refs(wr)
            self.stats["completions_accepted"] += 1
            self._record_event(
                "completion_accepted",
                "completion_ok",
                f"WR {wr.wr_uid} completed once via CQE {completion.cqe_id}",
                at=completion.timestamp,
                connection_id=wr.connection_id,
                qp_generation=completion.qp_generation,
                details={"operation_id": wr.operation_id, "sequence": wr.sequence},
            )
            return CompletionDecision(
                True,
                WrState.COMPLETED.value,
                None,
                wr.wr_uid,
                {"cqe_id": completion.cqe_id},
            )

    def fail_work_request(
        self,
        wr_uid: str,
        code: str,
        message: str,
        *,
        at: float | None = None,
        source: str = "local_fence",
    ) -> WorkRequest:
        with self.lock:
            wr = self.work_requests.require(wr_uid)
            timestamp = self.now(at)
            if not wr.is_terminal:
                wr.state = WrState.FAILED.value
                wr.completed_at = timestamp
                wr.error_code = code
                wr.completion_source = source
                session = self.qps.get(wr.connection_id)
                if session is not None:
                    session.send_queue.update_state(wr)
                self._mark_operation_terminal(
                    wr, WrState.FAILED.value, at=timestamp, source=source, error_code=code
                )
                self._release_wr_refs(wr)
            self._record_event(
                "work_request_failed", code, message, at=timestamp,
                connection_id=wr.connection_id, qp_generation=wr.qp_generation,
                details={"wr_uid": wr_uid},
            )
            return wr

    def post_receive(
        self,
        connection_id: str,
        buffer_ref: MemoryRef | None = None,
        *,
        recv_uid: str | None = None,
        at: float | None = None,
    ) -> dict[str, Any]:
        """Post one receive buffer to the connection's generation-scoped RQ."""
        with self.lock:
            session = self.qps.require(connection_id)
            if session.state == QpState.TERMINATED.value:
                raise ConnectionStateError(
                    f"connection {connection_id} is terminated",
                    code=ErrorCode.CONNECTION_TERMINATED,
                )
            identifier = recv_uid or self._next_id("recv")
            slot = session.receive_queue.post(identifier, session.generation, buffer_ref)
            self._record_event(
                "receive_posted",
                "rq_posted",
                f"RQ slot {identifier} posted on QP generation {session.generation}",
                at=self.now(at),
                connection_id=connection_id,
                qp_generation=session.generation,
                details={"recv_uid": identifier, "generation": slot.generation},
            )
            return {
                "recv_uid": identifier,
                "generation": slot.generation,
                "state": slot.state,
            }

    def begin_recovery(
        self,
        connection_id: str,
        *,
        reason: str = "link_error",
        at: float | None = None,
        deadline_s: float | None = None,
    ) -> dict[str, Any]:
        with self.lock:
            session = self.qps.require(connection_id)
            if session.state == QpState.TERMINATED.value:
                raise ConnectionStateError(
                    "cannot recover terminated connection",
                    code=ErrorCode.CONNECTION_TERMINATED,
                )
            timestamp = self.now(at)
            deadline = timestamp + (
                self.limits.recovery_deadline_s if deadline_s is None else deadline_s
            )
            old_generation = session.generation
            drained = self.poll_cq(session.local_cq_id)
            session.state = QpState.RECOVERING.value
            session.recovery_started_at = timestamp
            session.recovery_deadline_at = deadline
            fenced_wrs: list[str] = []
            for wr in list(self.work_requests.values()):
                if (
                    wr.connection_id == connection_id
                    and wr.qp_generation == old_generation
                    and not wr.is_terminal
                ):
                    wr.state = WrState.FENCED.value
                    session.send_queue.update_state(wr)
                    fenced_wrs.append(wr.wr_uid)
                    self._release_wr_refs(wr)
            fenced_sq = session.send_queue.fence_generation(old_generation)
            fenced_rq = session.receive_queue.fence_generation(old_generation)
            self.stats["recoveries_started"] += 1
            self._record_event(
                "recovery_started",
                "qp_error_recovery",
                f"connection {connection_id} fenced QP generation {old_generation} "
                f"after {reason}",
                at=timestamp,
                connection_id=connection_id,
                qp_generation=old_generation,
                details={
                    "reason": reason,
                    "deadline_at": deadline,
                    "drained_cqes": len(drained),
                    "fenced_wrs": fenced_wrs,
                    "fenced_sq_sequences": fenced_sq,
                    "fenced_rq_slots": fenced_rq,
                },
            )
            return {
                "connection_id": connection_id,
                "old_generation": old_generation,
                "started_at": timestamp,
                "deadline_at": deadline,
                "drained_decisions": [decision.as_dict() for decision in drained],
                "fenced_wr_uids": fenced_wrs,
                "fenced_sq_sequences": fenced_sq,
                "fenced_rq_slots": fenced_rq,
            }

    def rebuild_qp(
        self,
        connection_id: str,
        remote_identity: Any,
        *,
        path_id: str | None = None,
        at: float | None = None,
        new_worker_id: str | None = None,
        new_cq_id: str | None = None,
        local_qpn: int | None = None,
        remote_qpn: int | None = None,
    ) -> QpGeneration:
        with self.lock:
            session = self.qps.require(connection_id)
            if session.state == QpState.TERMINATED.value:
                raise ConnectionStateError(
                    "cannot rebuild terminated connection",
                    code=ErrorCode.CONNECTION_TERMINATED,
                )
            timestamp = self.now(at)
            if session.recovery_deadline_at is not None and timestamp > session.recovery_deadline_at:
                raise RdmaValidatorError(
                    "QP rebuild passed recovery deadline",
                    code=ErrorCode.RECOVERY_DEADLINE,
                )
            new_generation = session.generation + 1
            qpn = local_qpn if local_qpn is not None else self.qpn_counter
            self.qpn_counter = max(self.qpn_counter, qpn + 1)
            if new_worker_id is not None:
                self.add_worker(new_worker_id, session.local_node_id)
                session.local_worker_id = new_worker_id
            if new_cq_id is not None:
                self.create_cq(new_cq_id, session.local_worker_id)
                session.local_cq_id = new_cq_id
            session.remote_identity = remote_identity
            if remote_qpn is not None:
                session.remote_qpn = remote_qpn
            if path_id is not None:
                session.path_id = path_id
            session.generation = new_generation
            session.state = QpState.RTS.value
            session.recovery_count += 1
            record = QpGeneration(
                connection_id=connection_id,
                qp_id=session.qp_id,
                generation=new_generation,
                local_qpn=qpn,
                remote_qpn=session.remote_qpn or 0,
                path_id=session.path_id,
                remote=remote_identity,
                started_at=timestamp,
            )
            session.generations.append(record)
            self.stats["qps_rebuilt"] += 1
            self._record_event(
                "qp_rebuilt",
                "qp_generation_fenced",
                f"connection {connection_id} active on generation {new_generation}",
                at=timestamp,
                connection_id=connection_id,
                qp_generation=new_generation,
                details={
                    "local_qpn": qpn,
                    "remote_qpn": session.remote_qpn,
                    "worker_id": session.local_worker_id,
                    "cq_id": session.local_cq_id,
                    "remote_identity": remote_identity.fingerprint(),
                    "path_id": session.path_id,
                },
            )
            return record

    def finish_recovery(
        self,
        connection_id: str,
        *,
        at: float | None = None,
        report: dict[str, Any] | None = None,
    ) -> ConnectionSession:
        with self.lock:
            session = self.qps.require(connection_id)
            timestamp = self.now(at)
            if session.recovery_started_at is not None:
                elapsed = timestamp - session.recovery_started_at
                if elapsed > self.limits.recovery_deadline_s + 1e-9:
                    raise RdmaValidatorError(
                        f"recovery took {elapsed:.3f}s > {self.limits.recovery_deadline_s}s",
                        code=ErrorCode.RECOVERY_DEADLINE,
                    )
            session.recovered_at = timestamp
            session.last_recovery_report = report or {}
            self._record_event(
                "recovery_finished",
                "recovery_complete",
                f"connection {connection_id} recovered in "
                f"{timestamp - (session.recovery_started_at or timestamp):.3f}s",
                at=timestamp,
                connection_id=connection_id,
                qp_generation=session.generation,
                details=report or {},
            )
            return session

    def terminate_connection(
        self,
        connection_id: str,
        code: str = ErrorCode.CONNECTION_TERMINATED,
        message: str = "connection failed and is explicitly terminated",
        *,
        at: float | None = None,
    ) -> ConnectionSession:
        with self.lock:
            session = self.qps.require(connection_id)
            if session.state == QpState.TERMINATED.value:
                return session
            timestamp = self.now(at)
            current_generation = session.generation
            for wr in list(self.work_requests.values()):
                if wr.connection_id != connection_id or wr.is_terminal:
                    continue
                wr.state = WrState.FAILED.value
                wr.completed_at = timestamp
                wr.error_code = code
                wr.completion_source = "connection_terminated"
                session.send_queue.update_state(wr)
                self._mark_operation_terminal(
                    wr,
                    WrState.FAILED.value,
                    at=timestamp,
                    source="connection_terminated",
                    error_code=code,
                )
                self._release_wr_refs(wr)
            session.send_queue.fence_generation(current_generation)
            session.receive_queue.fence_generation(current_generation)
            cq = self.cqs.get(session.local_cq_id)
            if cq is not None:
                for completion in cq.drain():
                    self.quarantine.add(completion)
            session.state = QpState.TERMINATED.value
            session.terminated_at = timestamp
            session.termination_code = code
            session.termination_message = message
            self.stats["connections_terminated"] += 1
            self._record_event(
                "connection_terminated",
                code,
                message,
                at=timestamp,
                connection_id=connection_id,
                qp_generation=current_generation,
            )
            return session

    def reconcile_operation(
        self,
        connection_id: str,
        operation_id: str,
        *,
        at: float | None = None,
    ) -> Any:
        with self.lock:
            operation = self.operations.require(operation_id)
            receipt = self.remote_memory.write_ledger.has_operation(
                connection_id, operation_id
            )
            timestamp = self.now(at)
            related = [
                wr
                for wr in self.work_requests.values()
                if wr.connection_id == connection_id and wr.operation_id == operation_id
            ]
            if receipt is not None:
                for wr in related:
                    if not wr.is_terminal:
                        wr.state = WrState.RECONCILED.value
                        wr.completed_at = timestamp
                        wr.completion_source = "peer_ledger"
                        wr.receipt_id = receipt.receipt_id
                        session = self.qps.get(connection_id)
                        if session is not None:
                            session.send_queue.completed_sequences.add(wr.sequence)
                            session.send_queue.update_state(wr)
                        self._release_wr_refs(wr)
                operation.completion_count = max(operation.completion_count, 1)
                operation.remote_apply_count = 1
                operation.state = WrState.RECONCILED.value
                operation.terminal_at = timestamp
                operation.completion_source = "peer_ledger"
                self.stats["operations_reconciled"] += 1
                self._record_event(
                    "operation_reconciled",
                    "peer_ledger_match",
                    f"operation {operation_id} was applied exactly once before recovery",
                    at=timestamp,
                    connection_id=connection_id,
                    qp_generation=self.qps.require(connection_id).generation,
                    details={"receipt_id": receipt.receipt_id, "digest": receipt.digest},
                )
            return receipt

    def retry_operation(
        self,
        connection_id: str,
        operation_id: str,
        *,
        source: MemoryRef,
        destination: MemoryRef,
        user_wr_id: int | None = None,
        at: float | None = None,
    ) -> WorkRequest:
        with self.lock:
            operation = self.operations.require(operation_id)
            previous = self.work_requests.get(operation.latest_wr_uid or "")
            if previous is None:
                raise KeyError(f"no previous WR for operation {operation_id}")
            retry_wr = self.post_write(
                connection_id,
                previous.payload,
                operation_id=operation_id,
                user_wr_id=previous.user_wr_id if user_wr_id is None else user_wr_id,
                source=source,
                destination=destination,
                at=at,
            )
            if not previous.is_terminal:
                previous.state = WrState.SUPERSEDED.value
                previous.completed_at = self.now(at)
                previous.completion_source = "recovery_retry_superseded"
                session = self.qps.get(connection_id)
                if session is not None:
                    session.send_queue.update_state(previous)
                self._record_event(
                    "old_attempt_superseded",
                    "retry_generation_fenced",
                    f"old WR {previous.wr_uid} is superseded by retry {retry_wr.wr_uid}",
                    at=self.now(at),
                    connection_id=connection_id,
                    qp_generation=previous.qp_generation,
                    details={"operation_id": operation_id, "retry_wr_uid": retry_wr.wr_uid},
                )
            return retry_wr

    def memory_report(self) -> dict[str, Any]:
        with self.lock:
            cq_snapshots = [cq.snapshot() for cq in self.cqs.values()]
            completion_entries = sum(item["entries"] for item in cq_snapshots)
            completion_bytes = sum(item["bytes"] for item in cq_snapshots)
            return {
                "qp_sessions": self.qps.snapshot(),
                "work_requests": self.work_requests.snapshot(),
                "logical_operations": self.operations.snapshot(),
                "completion_queues": cq_snapshots,
                "completion_totals": {
                    "entries": completion_entries,
                    "max_entries": self.limits.completion_max_entries,
                    "bytes": completion_bytes,
                    "max_bytes": self.limits.completion_max_bytes,
                    "within_budget": (
                        completion_entries <= self.limits.completion_max_entries
                        and completion_bytes <= self.limits.completion_max_bytes
                    ),
                },
                "memory_local": self.local_memory.snapshot(),
                "memory_remote": self.remote_memory.snapshot(),
                "quarantine": self.quarantine.snapshot(),
                "audit_events": self.events.snapshot(),
                "workers": dict(self.workers),
                "stats": dict(self.stats),
            }
