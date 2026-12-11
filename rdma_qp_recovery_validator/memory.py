"""Tenant-aware memory-region registry with recycling-key fencing.

A numeric lkey/rkey is only an index.  The authoritative binding is
``(endpoint, tenant_id, mr_id, version, key)``.  Reusing a key after
deregistration therefore cannot make an old request address another tenant's
active registration.
"""

from __future__ import annotations

import hashlib
from collections import deque
from dataclasses import dataclass
from typing import Any

from .bounded import BoundedRegistry, BoundedRing
from .models import (
    ErrorCode,
    Limits,
    MemoryRegistration,
    MemoryRef,
    RdmaValidatorError,
    StaleBindingError,
    WriteReceipt,
)


def payload_digest(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


class KeyNamespace:
    """Deterministic key allocator that recycles deregistered numeric keys."""

    def __init__(self, name: str, start: int = 0x1000, step: int = 0x100) -> None:
        self.name = name
        self.next_key = start
        self.step = step
        self.free: deque[int] = deque()
        self.allocated = 0
        self.reused = 0

    def allocate(self, requested: int | None = None) -> int:
        if requested is not None:
            self.allocated += 1
            return int(requested)
        if self.free:
            key = self.free.popleft()
            self.reused += 1
            self.allocated += 1
            return key
        key = self.next_key
        self.next_key += self.step
        self.allocated += 1
        return key

    def release(self, key: int) -> None:
        self.free.append(int(key))

    def snapshot(self) -> dict[str, int]:
        return {
            "next_key": self.next_key,
            "free_keys": len(self.free),
            "allocated": self.allocated,
            "reused": self.reused,
        }


@dataclass(frozen=True)
class RetiredRegistration:
    endpoint: str
    tenant_id: str
    mr_id: str
    version: int
    lkey: int
    rkey: int
    deregistered_at: float

    def memory_size(self) -> int:
        return 160 + sum(
            len(value.encode("utf-8"))
            for value in (self.endpoint, self.tenant_id, self.mr_id)
        )


class WriteDedupLedger:
    """Bounded idempotency ledger for one responder memory plane."""

    def __init__(self, limits: Limits) -> None:
        self.limits = limits
        self.registry = BoundedRegistry(
            "write_dedup_ledger",
            limits.write_ledger_max_entries,
            limits.write_ledger_max_bytes,
            size_fn=WriteReceipt.memory_size,
        )
        self.replay_writes = 0

    @staticmethod
    def key(connection_id: str, operation_id: str) -> str:
        return f"{connection_id}\x00{operation_id}"

    def record(
        self,
        *,
        receipt_id: str,
        connection_id: str,
        operation_id: str,
        registration: MemoryRegistration,
        address: int,
        payload: bytes,
        applied_at: float,
    ) -> tuple[WriteReceipt, bool]:
        digest = payload_digest(payload)
        storage_key = self.key(connection_id, operation_id)
        existing = self.registry.get(storage_key)
        if existing is not None:
            if existing.digest != digest:
                raise RdmaValidatorError(
                    "same operation_id carried different payload",
                    code=ErrorCode.IDEMPOTENCY_CONFLICT,
                    details={"operation_id": operation_id},
                )
            self.replay_writes += 1
            return existing, True

        receipt = WriteReceipt(
            receipt_id=receipt_id,
            connection_id=connection_id,
            operation_id=operation_id,
            tenant_id=registration.tenant_id,
            mr_id=registration.mr_id,
            version=registration.version,
            rkey=registration.rkey,
            address=address,
            length=len(payload),
            digest=digest,
            applied_at=applied_at,
        )
        self.registry.add(storage_key, receipt)
        return receipt, False

    def has_operation(self, connection_id: str, operation_id: str) -> WriteReceipt | None:
        return self.registry.get(self.key(connection_id, operation_id))

    def applied_operation_ids(self, connection_id: str) -> list[str]:
        prefix = f"{connection_id}\x00"
        return [
            key[len(prefix):]
            for key in self.registry.keys()
            if key.startswith(prefix)
        ]

    def snapshot(self) -> dict[str, object]:
        return self.registry.snapshot()


class MemoryRegistry:
    """One endpoint's registered MR table and numeric key namespaces."""

    def __init__(self, endpoint: str, limits: Limits | None = None) -> None:
        self.endpoint = endpoint
        self.limits = limits or Limits()
        self.table = BoundedRegistry(
            f"memory_registry:{endpoint}",
            self.limits.memory_registry_max_entries,
            self.limits.memory_registry_max_bytes,
            size_fn=MemoryRegistration.memory_size,
        )
        self.lkey_space = KeyNamespace(f"{endpoint}:lkey", start=0x1000, step=0x100)
        self.rkey_space = KeyNamespace(f"{endpoint}:rkey", start=0x2000, step=0x100)
        self._by_lkey: dict[int, MemoryRegistration] = {}
        self._by_rkey: dict[int, MemoryRegistration] = {}
        self._active_refs: dict[str, int] = {}
        self.retired = BoundedRing(
            f"retired_mr_versions:{endpoint}",
            max_entries=self.limits.memory_registry_max_entries * 2,
            max_bytes=self.limits.memory_registry_max_bytes,
            size_fn=RetiredRegistration.memory_size,
        )
        self.write_ledger = WriteDedupLedger(self.limits)
        self.denied_accesses = 0
        self.allowed_accesses = 0
        self.cross_tenant_denials = 0

    @staticmethod
    def storage_key(tenant_id: str, mr_id: str) -> str:
        return f"{tenant_id}:{mr_id}"

    @staticmethod
    def reference_key(registration: MemoryRegistration) -> str:
        return f"{registration.tenant_id}:{registration.mr_id}:{registration.version}"

    def register(
        self,
        tenant_id: str,
        mr_id: str,
        size: int,
        *,
        version: int = 1,
        iova: int | None = None,
        access: str = "rw",
        lkey: int | None = None,
        rkey: int | None = None,
        created_at: float = 0.0,
        preserve_backing: bytearray | None = None,
    ) -> MemoryRegistration:
        if size <= 0:
            raise ValueError("memory region size must be positive")
        if not access or any(character not in {"r", "w"} for character in access):
            raise ValueError("memory access must be a non-empty subset of 'r' and 'w'")
        key = self.storage_key(tenant_id, mr_id)
        if key in self.table:
            raise RdmaValidatorError(
                f"MR {key} is already registered; reregister/deregister first",
                code=ErrorCode.RESOURCE_LIMIT,
            )
        lkey_value = self.lkey_space.allocate(lkey)
        rkey_value = self.rkey_space.allocate(rkey)
        if lkey_value in self._by_lkey:
            raise RdmaValidatorError(
                f"lkey {lkey_value:#x} is still active",
                code=ErrorCode.KEY_BINDING_MISMATCH,
            )
        if rkey_value in self._by_rkey:
            raise RdmaValidatorError(
                f"rkey {rkey_value:#x} is still active",
                code=ErrorCode.KEY_BINDING_MISMATCH,
            )
        if iova is None:
            iova = 0x100000 + (len(self.table) * 0x100000)
        backing = preserve_backing if preserve_backing is not None else bytearray(size)
        if len(backing) != size:
            raise ValueError("preserved backing length does not match MR size")
        registration = MemoryRegistration(
            endpoint=self.endpoint,
            tenant_id=tenant_id,
            mr_id=mr_id,
            version=version,
            lkey=lkey_value,
            rkey=rkey_value,
            iova=iova,
            length=size,
            access=access,
            created_at=created_at,
            backing=backing,
        )
        self.table.add(key, registration)
        self._by_lkey[lkey_value] = registration
        self._by_rkey[rkey_value] = registration
        return registration

    def reregister(
        self,
        tenant_id: str,
        mr_id: str,
        *,
        created_at: float = 0.0,
        access: str = "rw",
        lkey: int | None = None,
        rkey: int | None = None,
    ) -> MemoryRegistration:
        old = self.require(tenant_id, mr_id)
        old_version = old.version
        backing = old.backing
        size = old.length
        iova = old.iova
        self.deregister(tenant_id, mr_id, expected_version=old_version, at=created_at)
        return self.register(
            tenant_id,
            mr_id,
            size,
            version=old_version + 1,
            iova=iova,
            access=access,
            lkey=lkey,
            rkey=rkey,
            created_at=created_at,
            preserve_backing=backing,
        )

    def require(self, tenant_id: str, mr_id: str) -> MemoryRegistration:
        registration = self.table.get(self.storage_key(tenant_id, mr_id))
        if registration is None:
            raise KeyError(f"MR {tenant_id}/{mr_id} is not registered on {self.endpoint}")
        return registration

    def deregister(
        self,
        tenant_id: str,
        mr_id: str,
        *,
        expected_version: int | None = None,
        at: float = 0.0,
        force: bool = False,
    ) -> MemoryRegistration:
        registration = self.require(tenant_id, mr_id)
        if expected_version is not None and registration.version != expected_version:
            raise StaleBindingError(
                f"cannot deregister version {expected_version}; current is "
                f"{registration.version}",
                code=ErrorCode.STALE_MR_VERSION,
            )
        ref_key = self.reference_key(registration)
        if not force and self._active_refs.get(ref_key, 0) > 0:
            raise RdmaValidatorError(
                f"MR {tenant_id}/{mr_id} v{registration.version} still has "
                f"{self._active_refs[ref_key]} active QP references",
                code=ErrorCode.MR_IN_USE,
                details={"active_references": self._active_refs[ref_key]},
            )
        self._by_lkey.pop(registration.lkey, None)
        self._by_rkey.pop(registration.rkey, None)
        self.lkey_space.release(registration.lkey)
        self.rkey_space.release(registration.rkey)
        self.table.discard(self.storage_key(tenant_id, mr_id))
        registration.state = "DEREGISTERED"
        registration.deregistered_at = at
        self.retired.add(
            RetiredRegistration(
                endpoint=self.endpoint,
                tenant_id=tenant_id,
                mr_id=mr_id,
                version=registration.version,
                lkey=registration.lkey,
                rkey=registration.rkey,
                deregistered_at=at,
            )
        )
        self._active_refs.pop(ref_key, None)
        return registration

    def add_reference(self, registration: MemoryRegistration) -> None:
        key = self.reference_key(registration)
        self._active_refs[key] = self._active_refs.get(key, 0) + 1

    def release_reference(self, registration: MemoryRegistration) -> None:
        key = self.reference_key(registration)
        count = self._active_refs.get(key, 0) - 1
        if count <= 0:
            self._active_refs.pop(key, None)
        else:
            self._active_refs[key] = count

    def active_reference_count(self, registration: MemoryRegistration) -> int:
        return self._active_refs.get(self.reference_key(registration), 0)

    def validate_ref(
        self,
        ref: MemoryRef,
        operation: str,
        key_role: str,
    ) -> MemoryRegistration:
        if not ref.interval_valid():
            self.denied_accesses += 1
            raise StaleBindingError(
                "memory interval is outside the registered MR",
                code=ErrorCode.MR_RANGE_VIOLATION,
                details={"ref": ref.binding_tuple()},
            )

        key_map = self._by_lkey if key_role == "lkey" else self._by_rkey
        actual_key = ref.lkey if key_role == "lkey" else ref.rkey
        key_code = (
            ErrorCode.LKEY_REUSED_CROSS_TENANT
            if key_role == "lkey"
            else ErrorCode.RKEY_REUSED_CROSS_TENANT
        )
        key_name = key_role
        owner = key_map.get(actual_key)
        current = self.table.get(self.storage_key(ref.tenant_id, ref.mr_id))

        if current is None or current.version != ref.version:
            if owner is not None and owner.tenant_id != ref.tenant_id:
                self.denied_accesses += 1
                self.cross_tenant_denials += 1
                raise StaleBindingError(
                    f"old {key_name} {actual_key:#x} now belongs to tenant "
                    f"{owner.tenant_id}/{owner.mr_id} v{owner.version}; "
                    f"old binding is {ref.tenant_id}/{ref.mr_id} v{ref.version}",
                    code=key_code,
                    details={
                        "requested_tenant": ref.tenant_id,
                        "current_tenant": owner.tenant_id,
                        "requested_mr": ref.mr_id,
                        "current_mr": owner.mr_id,
                        "requested_version": ref.version,
                        "current_version": owner.version,
                        "key": actual_key,
                    },
                )
            self.denied_accesses += 1
            code = (
                ErrorCode.MR_DEREGISTERED
                if current is None
                else ErrorCode.STALE_MR_VERSION
            )
            raise StaleBindingError(
                f"memory binding version {ref.version} is not current",
                code=code,
                details={
                    "requested": ref.identity(),
                    "current_version": current.version if current else None,
                    "key_owner": owner.identity() if owner else None,
                },
            )

        expected_key = current.lkey if key_role == "lkey" else current.rkey
        if actual_key != expected_key:
            self.denied_accesses += 1
            raise StaleBindingError(
                f"{key_name} binding mismatch for {ref.tenant_id}/{ref.mr_id}",
                code=ErrorCode.KEY_BINDING_MISMATCH,
            )
        if current.endpoint != ref.endpoint:
            self.denied_accesses += 1
            raise StaleBindingError(
                "memory endpoint mismatch", code=ErrorCode.KEY_BINDING_MISMATCH
            )
        if not current.has_permission(operation):
            self.denied_accesses += 1
            raise StaleBindingError(
                f"MR {current.tenant_id}/{current.mr_id} lacks {operation} permission",
                code=ErrorCode.MR_PERMISSION_DENIED,
            )
        self.allowed_accesses += 1
        return current

    def perform_write(
        self,
        ref: MemoryRef,
        payload: bytes,
        *,
        connection_id: str,
        operation_id: str,
        receipt_id: str,
        at: float,
        enforce_idempotency: bool = True,
    ) -> tuple[WriteReceipt, bool]:
        registration = self.validate_ref(ref, "write", "rkey")
        if len(payload) != ref.length:
            raise ValueError("write payload length must equal bound interval length")
        if enforce_idempotency:
            receipt, duplicate = self.write_ledger.record(
                receipt_id=receipt_id,
                connection_id=connection_id,
                operation_id=operation_id,
                registration=registration,
                address=ref.address,
                payload=payload,
                applied_at=at,
            )
            if duplicate:
                return receipt, True
        else:
            receipt = WriteReceipt(
                receipt_id=receipt_id,
                connection_id=connection_id,
                operation_id=operation_id,
                tenant_id=registration.tenant_id,
                mr_id=registration.mr_id,
                version=registration.version,
                rkey=registration.rkey,
                address=ref.address,
                length=len(payload),
                digest=payload_digest(payload),
                applied_at=at,
            )
        start = ref.offset
        registration.backing[start : start + len(payload)] = payload
        return receipt, False

    def perform_read(self, ref: MemoryRef) -> bytes:
        registration = self.validate_ref(ref, "read", "lkey")
        start = ref.offset
        return bytes(registration.backing[start : start + ref.length])

    def peek_bytes(self, tenant_id: str, mr_id: str, offset: int = 0, length: int | None = None) -> bytes:
        registration = self.require(tenant_id, mr_id)
        if length is None:
            length = registration.length - offset
        return bytes(registration.backing[offset : offset + length])

    def snapshot(self) -> dict[str, Any]:
        return {
            "endpoint": self.endpoint,
            "registry": self.table.snapshot(),
            "lkey_namespace": self.lkey_space.snapshot(),
            "rkey_namespace": self.rkey_space.snapshot(),
            "retired_versions": self.retired.snapshot(),
            "write_ledger": self.write_ledger.snapshot(),
            "active_reference_count": sum(self._active_refs.values()),
            "allowed_accesses": self.allowed_accesses,
            "denied_accesses": self.denied_accesses,
            "cross_tenant_denials": self.cross_tenant_denials,
        }
