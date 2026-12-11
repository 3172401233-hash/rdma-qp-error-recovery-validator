"""Completion queues and send/receive queue cursors with generation fences."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import Any

from .models import Completion, Limits, MemoryRef, QpState, WorkRequest


class CompletionQueueOverflow(RuntimeError):
    pass


class CompletionQueue:
    """A real bounded CQ ring represented by explicit CQE objects."""

    def __init__(self, cq_id: str, worker_id: str, limits: Limits | None = None) -> None:
        self.limits = limits or Limits()
        self.cq_id = cq_id
        self.worker_id = worker_id
        self.max_entries = self.limits.cq_depth
        self.max_bytes = self.limits.cq_max_bytes
        self._entries: deque[Completion] = deque()
        self._bytes = 0
        self.peak_entries = 0
        self.peak_bytes = 0
        self.polled = 0
        self.overflow_rejects = 0

    def push(self, completion: Completion) -> None:
        size = completion.memory_size()
        if len(self._entries) >= self.max_entries or self._bytes + size > self.max_bytes:
            self.overflow_rejects += 1
            raise CompletionQueueOverflow(
                f"CQ {self.cq_id} overflow: entries {len(self._entries)}/"
                f"{self.max_entries}, bytes {self._bytes + size}/{self.max_bytes}"
            )
        self._entries.append(completion)
        self._bytes += size
        self.peak_entries = max(self.peak_entries, len(self._entries))
        self.peak_bytes = max(self.peak_bytes, self._bytes)

    def poll(self) -> Completion | None:
        if not self._entries:
            return None
        completion = self._entries.popleft()
        self._bytes -= completion.memory_size()
        self.polled += 1
        return completion

    def drain(self) -> list[Completion]:
        items = list(self._entries)
        self._entries.clear()
        self._bytes = 0
        self.polled += len(items)
        return items

    def __len__(self) -> int:
        return len(self._entries)

    def snapshot(self) -> dict[str, Any]:
        return {
            "cq_id": self.cq_id,
            "worker_id": self.worker_id,
            "entries": len(self._entries),
            "max_entries": self.max_entries,
            "bytes": self._bytes,
            "max_bytes": self.max_bytes,
            "peak_entries": self.peak_entries,
            "peak_bytes": self.peak_bytes,
            "polled": self.polled,
            "overflow_rejects": self.overflow_rejects,
            "within_budget": len(self._entries) <= self.max_entries
            and self._bytes <= self.max_bytes,
        }


@dataclass
class SendSlot:
    sequence: int
    wr_uid: str
    user_wr_id: int
    generation: int
    state: str


class SendQueueLedger:
    """Connection-scoped SQ sequence ledger.

    Sequence numbers are monotonic across QP generations.  A generation change
    fences old slots instead of allowing their completions to mutate new slots.
    """

    def __init__(self) -> None:
        self.next_sequence = 1
        self.slots: dict[int, SendSlot] = {}
        self.completed_sequences: set[int] = set()
        self.fenced_generations: set[int] = set()

    def add(self, wr: WorkRequest) -> int:
        sequence = self.next_sequence
        self.next_sequence += 1
        wr.sequence = sequence
        self.slots[sequence] = SendSlot(
            sequence=sequence,
            wr_uid=wr.wr_uid,
            user_wr_id=wr.user_wr_id,
            generation=wr.qp_generation,
            state=wr.state,
        )
        return sequence

    def update_state(self, wr: WorkRequest) -> None:
        slot = self.slots.get(wr.sequence)
        if slot is not None:
            slot.state = wr.state

    def mark_completed(self, sequence: int) -> None:
        self.completed_sequences.add(sequence)
        slot = self.slots.get(sequence)
        if slot is not None:
            slot.state = "COMPLETED"

    def fence_generation(self, generation: int) -> list[int]:
        self.fenced_generations.add(generation)
        fenced = []
        for sequence, slot in self.slots.items():
            if slot.generation == generation and slot.state not in {
                "COMPLETED",
                "FAILED",
                "RECONCILED",
            }:
                slot.state = "FENCED"
                fenced.append(sequence)
        return fenced

    def active_current_slots(self, generation: int) -> list[SendSlot]:
        return [
            slot
            for slot in self.slots.values()
            if slot.generation == generation
            and slot.state in {"POSTED", "IN_FLIGHT", "RETRYING"}
        ]

    def alignment_issues(self, current_generation: int) -> list[str]:
        issues: list[str] = []
        for slot in self.slots.values():
            if (
                slot.state in {"POSTED", "IN_FLIGHT", "RETRYING"}
                and slot.generation != current_generation
            ):
                issues.append(
                    f"sequence {slot.sequence} is active on old generation {slot.generation}"
                )
        completed_known = {
            seq for seq in self.completed_sequences if seq in self.slots
        }
        if len(completed_known) != len(self.completed_sequences):
            issues.append("completion references unknown SQ sequence")
        return issues

    def snapshot(self) -> dict[str, Any]:
        states: dict[str, int] = {}
        for slot in self.slots.values():
            states[slot.state] = states.get(slot.state, 0) + 1
        return {
            "next_sequence": self.next_sequence,
            "slot_count": len(self.slots),
            "completed_count": len(self.completed_sequences),
            "state_counts": states,
            "fenced_generations": sorted(self.fenced_generations),
        }


@dataclass
class ReceiveSlot:
    recv_uid: str
    generation: int
    buffer_ref: MemoryRef | None
    state: str = "POSTED"


class ReceiveQueueLedger:
    """RQ posted-buffer ledger with explicit generation invalidation."""

    def __init__(self) -> None:
        self.slots: dict[str, ReceiveSlot] = {}
        self.order: deque[str] = deque()
        self.consumed: set[str] = set()
        self.fenced_generations: set[int] = set()

    def post(self, recv_uid: str, generation: int, buffer_ref: MemoryRef | None) -> ReceiveSlot:
        slot = ReceiveSlot(recv_uid=recv_uid, generation=generation, buffer_ref=buffer_ref)
        self.slots[recv_uid] = slot
        self.order.append(recv_uid)
        return slot

    def consume(self, recv_uid: str) -> ReceiveSlot:
        slot = self.slots[recv_uid]
        slot.state = "CONSUMED"
        self.consumed.add(recv_uid)
        return slot

    def fence_generation(self, generation: int) -> list[str]:
        self.fenced_generations.add(generation)
        fenced = []
        for recv_uid, slot in self.slots.items():
            if slot.generation == generation and slot.state == "POSTED":
                slot.state = "FENCED"
                fenced.append(recv_uid)
        return fenced

    def active_current(self, generation: int) -> list[ReceiveSlot]:
        return [
            slot
            for slot in self.slots.values()
            if slot.generation == generation and slot.state == "POSTED"
        ]

    def alignment_issues(self, current_generation: int) -> list[str]:
        return [
            f"RQ slot {slot.recv_uid} remains POSTED on old generation {slot.generation}"
            for slot in self.slots.values()
            if slot.state == "POSTED" and slot.generation != current_generation
        ]

    def snapshot(self) -> dict[str, Any]:
        states: dict[str, int] = {}
        for slot in self.slots.values():
            states[slot.state] = states.get(slot.state, 0) + 1
        return {
            "slot_count": len(self.slots),
            "consumed_count": len(self.consumed),
            "active_current_generation": None,
            "state_counts": states,
            "fenced_generations": sorted(self.fenced_generations),
        }


@dataclass
class ConnectionSession:
    connection_id: str
    tenant_id: str
    local_node_id: str
    local_worker_id: str
    local_cq_id: str
    remote_identity: Any
    qp_id: str
    local_qpn: int
    remote_qpn: int | None = None
    path_id: str = "path-0"
    state: str = QpState.RESET.value
    generation: int = 0
    created_at: float = 0.0
    recovery_count: int = 0
    recovery_started_at: float | None = None
    recovery_deadline_at: float | None = None
    recovered_at: float | None = None
    terminated_at: float | None = None
    termination_code: str | None = None
    termination_message: str | None = None
    send_queue: SendQueueLedger = field(default_factory=SendQueueLedger)
    receive_queue: ReceiveQueueLedger = field(default_factory=ReceiveQueueLedger)
    generations: list[QpGenerationLike] = field(default_factory=list)
    last_recovery_report: dict[str, Any] | None = None

    def current_generation_record(self) -> QpGenerationLike | None:
        for record in reversed(self.generations):
            if record.generation == self.generation:
                return record
        return None

    def memory_size(self) -> int:
        return 512 + sum(
            len(value.encode("utf-8"))
            for value in (
                self.connection_id,
                self.tenant_id,
                self.local_node_id,
                self.local_worker_id,
                self.local_cq_id,
                self.qp_id,
                self.path_id,
                self.state,
                self.termination_code or "",
                self.termination_message or "",
            )
        ) + len(self.generations) * 256


# Forward reference alias keeps dataclass annotations readable without a cycle.
QpGenerationLike = Any
