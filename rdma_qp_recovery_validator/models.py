"""Immutable identity, state and resource-limit models for the RDMA validator.

This package is an executable state-machine reference, not a kernel or hardware
RDMA stack.  Every verb is represented as an explicit in-process transition so
that generation fencing, key reuse, completion correlation and queue
reconciliation can be tested deterministically.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class QpState(str, Enum):
    RESET = "RESET"
    INIT = "INIT"
    RTR = "RTR"
    RTS = "RTS"
    ERROR = "ERROR"
    RECOVERING = "RECOVERING"
    TERMINATED = "TERMINATED"


class WrState(str, Enum):
    POSTED = "POSTED"
    IN_FLIGHT = "IN_FLIGHT"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    FENCED = "FENCED"
    RECONCILED = "RECONCILED"
    RETRYING = "RETRYING"
    SUPERSEDED = "SUPERSEDED"


class CqeStatus(str, Enum):
    SUCCESS = "SUCCESS"
    ERROR = "ERROR"


class MemoryState(str, Enum):
    ACTIVE = "ACTIVE"
    DEREGISTERED = "DEREGISTERED"


class ErrorCode:
    UNKNOWN_QP = "unknown_qp"
    CONNECTION_NOT_ACTIVE = "connection_not_active"
    CONNECTION_TERMINATED = "connection_terminated"
    INVALID_QP_TRANSITION = "invalid_qp_transition"
    STALE_QP_GENERATION = "stale_qp_generation"
    STALE_COMPLETION = "stale_completion"
    DUPLICATE_COMPLETION = "duplicate_completion"
    DUPLICATE_WRITE = "duplicate_remote_write"
    UNKNOWN_WORK_REQUEST = "unknown_work_request"
    STALE_MR_VERSION = "stale_mr_version"
    MR_DEREGISTERED = "mr_deregistered"
    LKEY_REUSED_CROSS_TENANT = "lkey_reused_cross_tenant"
    RKEY_REUSED_CROSS_TENANT = "rkey_reused_cross_tenant"
    KEY_BINDING_MISMATCH = "key_binding_mismatch"
    MR_PERMISSION_DENIED = "mr_permission_denied"
    MR_RANGE_VIOLATION = "mr_range_violation"
    MR_IN_USE = "mr_in_use"
    CQ_OVERFLOW = "cq_overflow"
    RESOURCE_LIMIT = "memory_limit_exceeded"
    RECOVERY_DEADLINE = "recovery_deadline_exceeded"
    QUEUE_MISALIGNED = "queue_misaligned"
    IDEMPOTENCY_CONFLICT = "idempotency_conflict"
    UNSUPPORTED_OPCODE = "unsupported_opcode"


TERMINAL_WR_STATES = frozenset(
    {
        WrState.COMPLETED.value,
        WrState.FAILED.value,
        WrState.RECONCILED.value,
        WrState.SUPERSEDED.value,
    }
)


@dataclass(frozen=True)
class Limits:
    """Hard ceilings for the four state families named in the requirement."""

    qp_max_entries: int = 256
    qp_max_bytes: int = 4 * 1024 * 1024
    work_request_max_entries: int = 8192
    work_request_max_bytes: int = 16 * 1024 * 1024
    completion_max_entries: int = 16_384
    completion_max_bytes: int = 8 * 1024 * 1024
    memory_registry_max_entries: int = 512
    memory_registry_max_bytes: int = 32 * 1024 * 1024
    cq_depth: int = 256
    cq_max_bytes: int = 512 * 1024
    write_ledger_max_entries: int = 8192
    write_ledger_max_bytes: int = 8 * 1024 * 1024
    audit_log_max_entries: int = 20_000
    quarantine_max_entries: int = 4_096
    recovery_deadline_s: float = 2.0
    throughput_floor: float = 0.80
    p99_increase_limit: float = 0.15

    def as_dict(self) -> dict[str, int | float]:
        return dataclasses_asdict(self)


def dataclasses_asdict(value: Any) -> dict[str, Any]:
    import dataclasses

    return dataclasses.asdict(value)


@dataclass(frozen=True)
class RemoteIdentity:
    """Immutable peer identity.

    A QP operation is valid only when its remote identity equals the active
    identity of the connection generation it was posted on.
    """

    node_id: str
    tenant_id: str
    endpoint_id: str
    address: str

    def key(self) -> tuple[str, str, str, str]:
        return (self.node_id, self.tenant_id, self.endpoint_id, self.address)

    def fingerprint(self) -> str:
        return ":".join(self.key())


@dataclass(frozen=True)
class MemoryRef:
    """Immutable memory-region plus operation interval binding."""

    endpoint: str
    tenant_id: str
    mr_id: str
    version: int
    lkey: int
    rkey: int
    mr_iova: int
    mr_length: int
    address: int
    length: int

    def identity(self) -> tuple[str, str, str, int]:
        return (self.endpoint, self.tenant_id, self.mr_id, self.version)

    def interval_valid(self) -> bool:
        return (
            self.length > 0
            and self.address >= self.mr_iova
            and self.address + self.length <= self.mr_iova + self.mr_length
        )

    @property
    def offset(self) -> int:
        return self.address - self.mr_iova

    def binding_tuple(self) -> tuple[Any, ...]:
        return (
            self.endpoint,
            self.tenant_id,
            self.mr_id,
            self.version,
            self.lkey,
            self.rkey,
            self.mr_iova,
            self.mr_length,
            self.address,
            self.length,
        )


@dataclass
class MemoryRegistration:
    endpoint: str
    tenant_id: str
    mr_id: str
    version: int
    lkey: int
    rkey: int
    iova: int
    length: int
    access: str = "rw"
    state: str = MemoryState.ACTIVE.value
    created_at: float = 0.0
    deregistered_at: float | None = None
    backing: bytearray = field(default_factory=bytearray, repr=False, compare=False)

    def ref(self, address: int | None = None, length: int | None = None) -> MemoryRef:
        if address is None:
            address = self.iova
        if length is None:
            length = self.length
        return MemoryRef(
            endpoint=self.endpoint,
            tenant_id=self.tenant_id,
            mr_id=self.mr_id,
            version=self.version,
            lkey=self.lkey,
            rkey=self.rkey,
            mr_iova=self.iova,
            mr_length=self.length,
            address=address,
            length=length,
        )

    def has_permission(self, operation: str) -> bool:
        if operation == "read":
            return "r" in self.access
        if operation == "write":
            return "w" in self.access
        return False

    def identity(self) -> tuple[str, str, str, int]:
        return (self.endpoint, self.tenant_id, self.mr_id, self.version)

    def memory_size(self) -> int:
        return (
            256
            + self.length
            + sum(len(value.encode("utf-8")) for value in (
                self.endpoint, self.tenant_id, self.mr_id, self.access, self.state
            ))
        )


@dataclass(frozen=True)
class QpGeneration:
    connection_id: str
    qp_id: str
    generation: int
    local_qpn: int
    remote_qpn: int
    path_id: str
    remote: RemoteIdentity
    started_at: float

    def fence_key(self) -> tuple[str, str, int]:
        return (self.connection_id, self.qp_id, self.generation)


@dataclass
class Completion:
    cqe_id: str
    wr_uid: str
    user_wr_id: int
    connection_id: str
    qp_id: str
    qp_generation: int
    local_qpn: int
    remote_qpn: int | None
    worker_id: str
    cq_id: str
    opcode: str
    status: str
    timestamp: float
    error_code: str | None = None
    payload_digest: str | None = None
    route_note: str | None = None

    def memory_size(self) -> int:
        return 256 + sum(
            len(str(value).encode("utf-8"))
            for value in (
                self.cqe_id,
                self.wr_uid,
                self.connection_id,
                self.qp_id,
                self.worker_id,
                self.cq_id,
                self.opcode,
                self.status,
                self.error_code or "",
                self.payload_digest or "",
                self.route_note or "",
            )
        )


@dataclass
class WorkRequest:
    wr_uid: str
    operation_id: str
    user_wr_id: int
    opcode: str
    connection_id: str
    qp_id: str
    qp_generation: int
    sequence: int
    worker_id: str
    cq_id: str
    source: MemoryRef | None
    destination: MemoryRef | None
    payload: bytes
    posted_at: float
    attempt: int = 1
    state: str = WrState.POSTED.value
    completed_at: float | None = None
    error_code: str | None = None
    completion_id: str | None = None
    completion_source: str | None = None
    receipt_id: str | None = None
    digest: str | None = None

    @property
    def is_terminal(self) -> bool:
        return self.state in TERMINAL_WR_STATES

    def memory_size(self) -> int:
        size = 384 + len(self.payload)
        for value in (
            self.wr_uid,
            self.operation_id,
            self.opcode,
            self.connection_id,
            self.qp_id,
            self.worker_id,
            self.cq_id,
            self.error_code or "",
            self.completion_id or "",
            self.completion_source or "",
            self.receipt_id or "",
            self.digest or "",
        ):
            size += len(value.encode("utf-8")) + 32
        return size


@dataclass
class LogicalOperation:
    operation_id: str
    connection_id: str
    opcode: str
    digest: str
    attempts: int = 0
    completion_count: int = 0
    remote_apply_count: int = 0
    state: str = WrState.POSTED.value
    first_wr_uid: str | None = None
    latest_wr_uid: str | None = None
    terminal_at: float | None = None
    completion_source: str | None = None
    error_code: str | None = None

    def memory_size(self) -> int:
        return 224 + sum(
            len(value.encode("utf-8"))
            for value in (
                self.operation_id,
                self.connection_id,
                self.opcode,
                self.digest,
                self.state,
                self.first_wr_uid or "",
                self.latest_wr_uid or "",
                self.completion_source or "",
                self.error_code or "",
            )
        )


@dataclass
class AuditEvent:
    timestamp: float
    kind: str
    code: str
    message: str
    connection_id: str | None = None
    qp_generation: int | None = None
    details: dict[str, Any] = field(default_factory=dict)

    def memory_size(self) -> int:
        return 192 + len(self.kind) + len(self.code) + len(self.message) + sum(
            len(str(key).encode()) + len(str(value).encode())
            for key, value in self.details.items()
        )


@dataclass
class WriteReceipt:
    receipt_id: str
    connection_id: str
    operation_id: str
    tenant_id: str
    mr_id: str
    version: int
    rkey: int
    address: int
    length: int
    digest: str
    applied_at: float

    def memory_size(self) -> int:
        return 256 + sum(
            len(value.encode("utf-8"))
            for value in (
                self.receipt_id,
                self.connection_id,
                self.operation_id,
                self.tenant_id,
                self.mr_id,
                self.digest,
            )
        )


class RdmaValidatorError(RuntimeError):
    code = "rdma_validator_error"

    def __init__(self, message: str, *, code: str | None = None, details: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        if code is not None:
            self.code = code
        self.details = details or {}


class ResourceLimitError(RdmaValidatorError):
    code = ErrorCode.RESOURCE_LIMIT


class StaleBindingError(RdmaValidatorError):
    code = ErrorCode.STALE_MR_VERSION


class ConnectionStateError(RdmaValidatorError):
    code = ErrorCode.CONNECTION_NOT_ACTIVE


class CompletionFenceError(RdmaValidatorError):
    code = ErrorCode.STALE_COMPLETION
