"""Unfenced legacy replay that reproduces the original RDMA recovery races.

This is deliberately a small unsafe model.  It resolves keys by numeric value,
correlates completions only by raw ``wr_id`` and retries without an operation
journal.  The acceptance run uses it only as a negative control; the safe guard
in :mod:`rdma_qp_recovery_validator.guard` must reject every symptom below.
"""

from __future__ import annotations

import random
from collections import Counter, defaultdict
from typing import Any


class LegacyRdmaReplay:
    def __init__(self, seed: int = 81724) -> None:
        self.seed = seed
        self.rng = random.Random(seed)
        self.regions: dict[str, dict[str, Any]] = {}
        self.key_owner: dict[int, str] = {}
        self.wr_records: dict[int, dict[str, Any]] = {}
        self.op_write_count: dict[str, int] = defaultdict(int)
        self.known_operations: set[str] = set()
        self.symptoms: Counter[str] = Counter()
        self.evidence: list[dict[str, Any]] = []
        self.timeline: list[dict[str, Any]] = []
        self.current_generation = 0

    def _event(self, at: float, kind: str, **details: Any) -> None:
        event = {"time_s": at, "kind": kind, **details}
        self.timeline.append(event)

    def register_region(
        self,
        region_id: str,
        tenant_id: str,
        size: int,
        keys: tuple[int, ...],
        initial: bytes = b"",
    ) -> None:
        buffer = bytearray(size)
        buffer[: len(initial)] = initial
        self.regions[region_id] = {
            "tenant_id": tenant_id,
            "buffer": buffer,
            "base_iova": 0,
            "keys": keys,
        }
        for key in keys:
            self.key_owner[key] = region_id
        self._event(0.01, "legacy_mr_register", region=region_id, tenant=tenant_id, keys=keys)

    def deregister_region(self, region_id: str, at: float) -> None:
        region = self.regions[region_id]
        for key in region["keys"]:
            if self.key_owner.get(key) == region_id:
                del self.key_owner[key]
        self._event(at, "legacy_mr_deregister", region=region_id, keys=region["keys"])

    def post_wr(
        self,
        wr_id: int,
        operation_id: str,
        *,
        generation: int,
        at: float,
        opcode: str = "WRITE",
    ) -> dict[str, Any]:
        record = {
            "wr_id": wr_id,
            "operation_id": operation_id,
            "generation": generation,
            "opcode": opcode,
            "posted_at": at,
            "completed": False,
            "completed_generation": None,
            "worker_id": f"worker-old-{generation}",
        }
        self.wr_records[wr_id] = record
        self.known_operations.add(operation_id)
        self._event(at, "legacy_wr_posted", wr_id=wr_id, operation=operation_id, generation=generation)
        return record

    def naive_write(
        self,
        *,
        wr_id: int,
        operation_id: str,
        key: int,
        payload: bytes,
        claimed_tenant: str,
        generation: int,
        at: float,
        note: str,
    ) -> str | None:
        owner = self.key_owner.get(key)
        if owner is None:
            self.symptoms["silent_dropped_write"] += 1
            self.evidence.append({
                "time_s": at,
                "type": "dropped_write",
                "operation_id": operation_id,
                "wr_id": wr_id,
                "key": key,
                "reason": "key no longer resolves and legacy path has no journal",
            })
            return None
        region = self.regions[owner]
        region["buffer"][0 : len(payload)] = payload
        self.op_write_count[operation_id] += 1
        cross_tenant = region["tenant_id"] != claimed_tenant
        if cross_tenant:
            self.symptoms["cross_tenant_write"] += 1
        if self.op_write_count[operation_id] > 1:
            self.symptoms["duplicate_remote_write"] += 1
        evidence = {
            "time_s": at,
            "type": "write",
            "note": note,
            "operation_id": operation_id,
            "wr_id": wr_id,
            "key": key,
            "claimed_tenant": claimed_tenant,
            "actual_region": owner,
            "actual_tenant": region["tenant_id"],
            "generation": generation,
            "write_number_for_operation": self.op_write_count[operation_id],
            "cross_tenant": cross_tenant,
            "payload_digest": __import__("hashlib").sha256(payload).hexdigest()[:16],
        }
        self.evidence.append(evidence)
        self._event(at, "legacy_write", **{k: v for k, v in evidence.items() if k != "payload_digest"})
        return owner

    def naive_read(
        self,
        *,
        wr_id: int,
        operation_id: str,
        key: int,
        length: int,
        claimed_tenant: str,
        generation: int,
        at: float,
    ) -> bytes:
        owner = self.key_owner[key]
        region = self.regions[owner]
        data = bytes(region["buffer"][:length])
        cross_tenant = region["tenant_id"] != claimed_tenant
        if cross_tenant:
            self.symptoms["cross_tenant_read"] += 1
        self.evidence.append({
            "time_s": at,
            "type": "read",
            "operation_id": operation_id,
            "wr_id": wr_id,
            "key": key,
            "claimed_tenant": claimed_tenant,
            "actual_region": owner,
            "actual_tenant": region["tenant_id"],
            "generation": generation,
            "cross_tenant": cross_tenant,
            "returned_prefix": data.decode("utf-8", errors="replace"),
        })
        return data

    def deliver_completion(
        self,
        wr_id: int,
        *,
        generation: int,
        at: float,
        worker_id: str,
        note: str,
    ) -> dict[str, Any]:
        wr = self.wr_records.get(wr_id)
        if wr is None:
            self.symptoms["unknown_completion"] += 1
            return {"accepted": False, "reason": "unknown wr_id"}
        if wr.get("completed"):
            self.symptoms["duplicate_completion"] += 1
        wr["completed"] = True
        wr["completed_generation"] = generation
        wrong_generation = wr["generation"] != generation
        if wrong_generation:
            self.symptoms["stale_cqe_completes_new_request"] += 1
        evidence = {
            "time_s": at,
            "type": "completion",
            "note": note,
            "wr_id": wr_id,
            "cqe_generation": generation,
            "wr_generation": wr["generation"],
            "worker_id": worker_id,
            "wrong_generation": wrong_generation,
            "completed_new_request": wrong_generation,
        }
        self.evidence.append(evidence)
        self._event(at, "legacy_cqe", **evidence)
        return {"accepted": True, "wrong_generation": wrong_generation}

    def run(self) -> dict[str, Any]:
        old_payload = b"OLD_A_WRITE_DATA"
        duplicate_payload = b"DUP_WRITE_ONCE!!"
        new_request_payload = b"NEW_GEN_REQUEST!"
        b_marker = b"B_TENANT_SECRET!"

        self.register_region(
            "mr-a-shared",
            "tenant-a",
            4096,
            keys=(0x1000, 0x2000),
            initial=b"A_ORIGINAL_REGION",
        )
        self.post_wr(42, "op-duplicate-around-reset", generation=0, at=0.03)
        self.post_wr(77, "op-stale-key-write", generation=0, at=0.02)
        self.post_wr(78, "op-stale-key-read", generation=0, at=0.025, opcode="READ")
        self.post_wr(88, "op-lost-queue-reset", generation=0, at=0.04)
        self.post_wr(99, "op-fatal-old-connection", generation=0, at=0.05)

        self.naive_write(
            wr_id=42,
            operation_id="op-duplicate-around-reset",
            key=0x2000,
            payload=duplicate_payload,
            claimed_tenant="tenant-a",
            generation=0,
            at=0.05,
            note="first completion path applies write before QP reset",
        )
        self.deliver_completion(42, generation=0, at=0.12, worker_id="worker-old-0",
                                note="successful pre-reset CQE")

        self._event(0.20, "qp_error", qp="qp-a", generation=0, reason="link_jitter")
        self._event(0.22, "legacy_reset_sq_rq", qp="qp-a", note="cursors cleared without journal reconciliation")
        self.symptoms["queue_cursor_divergence"] += 1

        self.deregister_region("mr-a-shared", at=0.25)
        self.register_region(
            "mr-b-reused",
            "tenant-b",
            4096,
            keys=(0x1000, 0x2000),
            initial=b_marker,
        )
        self._event(0.32, "key_reuse", lkey=hex(0x1000), rkey=hex(0x2000),
                    new_tenant="tenant-b")

        self.current_generation = 1
        self._event(0.40, "legacy_qp_rebuilt", qp="qp-a", generation=1, worker="worker-new-1")
        self.post_wr(42, "op-new-wr-id-reuse", generation=1, at=0.50)
        self.wr_records[42]["payload"] = new_request_payload

        self.naive_write(
            wr_id=77,
            operation_id="op-stale-key-write",
            key=0x2000,
            payload=old_payload,
            claimed_tenant="tenant-a",
            generation=0,
            at=0.55,
            note="delayed old WR executes after key reuse",
        )
        read_data = self.naive_read(
            wr_id=78,
            operation_id="op-stale-key-read",
            key=0x1000,
            length=len(b_marker),
            claimed_tenant="tenant-a",
            generation=0,
            at=0.56,
        )

        self.deliver_completion(42, generation=0, at=0.70, worker_id="worker-new-1",
                                note="late old QP CQE enters replacement worker")
        self.deliver_completion(42, generation=0, at=0.72, worker_id="worker-new-1",
                                note="duplicate late CQE for the reused raw wr_id")
        self.naive_write(
            wr_id=42,
            operation_id="op-duplicate-around-reset",
            key=0x2000,
            payload=duplicate_payload,
            claimed_tenant="tenant-a",
            generation=1,
            at=0.80,
            note="legacy recovery retries the already completed logical operation",
        )

        self._event(1.00, "fatal_qp_error", qp="qp-dead", generation=0)
        self.deliver_completion(99, generation=0, at=1.20, worker_id="worker-dead",
                                note="failed connection keeps polling old CQ")
        self.symptoms["old_work_consumed_after_failure"] += 1

        lost_operations = ["op-lost-queue-reset"]
        self.symptoms["silent_lost_write"] += len(lost_operations)
        tenant_b_prefix = bytes(self.regions["mr-b-reused"]["buffer"][:16])
        expected_symptoms = {
            "cross_tenant_write": 2,
            "cross_tenant_read": 1,
            "stale_cqe_completes_new_request": 1,
            "duplicate_remote_write": 1,
            "duplicate_completion": 1,
            "silent_lost_write": 1,
            "queue_cursor_divergence": 1,
            "old_work_consumed_after_failure": 1,
        }
        reproduced = all(self.symptoms[name] >= count for name, count in expected_symptoms.items())
        return {
            "tool": "legacy_unsafe_replay",
            "seed": self.seed,
            "reproduced": reproduced,
            "symptoms": dict(self.symptoms),
            "expected_symptoms": expected_symptoms,
            "lost_operations": lost_operations,
            "unresolved_operations": lost_operations,
            "cross_tenant_read_prefix": read_data.decode("utf-8", errors="replace"),
            "tenant_b_final_prefix_hex": tenant_b_prefix.hex(),
            "evidence": self.evidence,
            "timeline": self.timeline,
        }
