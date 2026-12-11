"""Shared in-memory fixtures for RDMA validator tests."""

from __future__ import annotations

from dataclasses import dataclass

from rdma_qp_recovery_validator.guard import SafeRdmaGuard
from rdma_qp_recovery_validator.models import Limits, MemoryRef, RemoteIdentity


@dataclass
class ConnectionFixture:
    guard: SafeRdmaGuard
    source_registration: object
    destination_registration: object
    remote_identity: RemoteIdentity
    source_ref: MemoryRef
    destination_ref: MemoryRef
    connection_id: str


def make_guard(**limits: int | float) -> SafeRdmaGuard:
    return SafeRdmaGuard(Limits(**limits))


def make_remote_identity(
    tenant_id: str = "tenant-a",
    connection_id: str = "conn-a",
) -> RemoteIdentity:
    return RemoteIdentity(
        node_id="node-remote",
        tenant_id=tenant_id,
        endpoint_id=f"qp-{connection_id}-remote",
        address=f"10.0.0.{abs(hash(connection_id)) % 250 + 2}:4791",
    )


def setup_connection(
    guard: SafeRdmaGuard | None = None,
    connection_id: str = "conn-a",
    tenant_id: str = "tenant-a",
    payload_length: int = 16,
    *,
    local_access: str = "rw",
    remote_access: str = "rw",
) -> ConnectionFixture:
    guard = guard or make_guard()
    source = guard.local_memory.register(
        tenant_id,
        f"mr-{connection_id}-src",
        4096,
        access=local_access,
    )
    destination = guard.remote_memory.register(
        tenant_id,
        f"mr-{connection_id}-dst",
        4096,
        access=remote_access,
    )
    remote = make_remote_identity(tenant_id, connection_id)
    guard.create_connection(
        connection_id,
        tenant_id=tenant_id,
        local_node_id="node-local",
        local_worker_id=f"worker-{connection_id}",
        local_cq_id=f"cq-{connection_id}",
        remote_identity=remote,
        qp_id=f"qp-{connection_id}",
        at=0.0,
    )
    return ConnectionFixture(
        guard=guard,
        source_registration=source,
        destination_registration=destination,
        remote_identity=remote,
        source_ref=source.ref(source.iova, payload_length),
        destination_ref=destination.ref(destination.iova, payload_length),
        connection_id=connection_id,
    )


def payload(index: int = 0, length: int = 16) -> bytes:
    text = f"RDMA-TEST-{index:0{max(0, length - 11)}d}"
    return text.encode()[:length].ljust(length, b"!")
