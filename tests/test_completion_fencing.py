import unittest

from rdma_qp_recovery_validator.models import (
    Completion,
    ConnectionStateError,
    ErrorCode,
    Limits,
    WrState,
)
from rdma_qp_recovery_validator.queues import CompletionQueue, CompletionQueueOverflow
from tests.factories import payload, setup_connection


class CompletionFencingTests(unittest.TestCase):
    def test_stale_cqe_entering_new_worker_does_not_complete_new_wr(self) -> None:
        fixture = setup_connection(payload_length=16)
        guard = fixture.guard

        old_wr = guard.post_write(
            "conn-a",
            payload(1),
            operation_id="op-old-generation",
            user_wr_id=42,
            source=fixture.source_ref,
            destination=fixture.destination_ref,
            at=0.01,
        )
        guard.execute_write(old_wr.wr_uid, at=0.02)
        guard.begin_recovery("conn-a", at=0.10)
        guard.rebuild_qp(
            "conn-a",
            fixture.remote_identity,
            at=0.20,
            new_worker_id="worker-a-2",
            new_cq_id="cq-a-2",
        )

        new_wr = guard.post_write(
            "conn-a",
            payload(2),
            operation_id="op-new-same-raw-wr-id",
            user_wr_id=42,
            source=fixture.source_ref,
            destination=fixture.destination_ref,
            at=0.30,
        )
        stale_cqe = guard.build_completion(
            old_wr,
            generation=0,
            cq_id="cq-a-2",
            worker_id="worker-a-2",
            at=0.40,
            route_note="late old QP completion",
        )
        guard.post_completion(stale_cqe)
        decisions = guard.poll_cq("cq-a-2")

        self.assertEqual(len(decisions), 1)
        self.assertFalse(decisions[0].accepted)
        self.assertEqual(decisions[0].code, ErrorCode.STALE_QP_GENERATION)
        self.assertEqual(
            guard.work_requests.require(old_wr.wr_uid).state, WrState.FENCED.value
        )
        self.assertEqual(
            guard.work_requests.require(new_wr.wr_uid).state, WrState.POSTED.value
        )
        self.assertEqual(len(guard.quarantine), 1)

        decision = guard.complete_write_trip(new_wr.wr_uid, at=0.50)
        self.assertTrue(decision.accepted)
        self.assertEqual(
            guard.work_requests.require(new_wr.wr_uid).state, WrState.COMPLETED.value
        )
        self.assertEqual(
            guard.work_requests.require(old_wr.wr_uid).state, WrState.FENCED.value
        )

    def test_duplicate_cqe_for_terminal_wr_is_rejected_once(self) -> None:
        fixture = setup_connection(payload_length=16)
        guard = fixture.guard
        wr = guard.post_write(
            "conn-a",
            payload(3),
            operation_id="op-duplicate-cqe",
            user_wr_id=7,
            source=fixture.source_ref,
            destination=fixture.destination_ref,
            at=0.0,
        )
        first = guard.complete_write_trip(wr.wr_uid, at=0.1)
        self.assertTrue(first.accepted)

        duplicate_cqe = guard.build_completion(wr, at=0.2)
        guard.post_completion(duplicate_cqe)
        decisions = guard.poll_cq(wr.cq_id)

        self.assertEqual(decisions[0].code, ErrorCode.DUPLICATE_COMPLETION)
        operation = guard.operations.require(wr.operation_id)
        self.assertEqual(operation.completion_count, 1)
        self.assertEqual(operation.remote_apply_count, 1)
        self.assertEqual(guard.stats["duplicate_completions_rejected"], 1)

    def test_terminated_connection_stops_consuming_completions_and_posts(self) -> None:
        fixture = setup_connection(payload_length=16)
        guard = fixture.guard
        wr = guard.post_write(
            "conn-a",
            payload(4),
            operation_id="op-terminated",
            user_wr_id=8,
            source=fixture.source_ref,
            destination=fixture.destination_ref,
            at=0.0,
        )
        guard.terminate_connection(
            "conn-a", code=ErrorCode.CONNECTION_TERMINATED, message="dead", at=1.0
        )
        late_cqe = guard.build_completion(wr, at=1.1)
        guard.post_completion(late_cqe)
        decisions = guard.poll_cq(wr.cq_id)
        self.assertEqual(decisions[0].code, ErrorCode.CONNECTION_TERMINATED)

        with self.assertRaises(ConnectionStateError) as context:
            guard.post_write(
                "conn-a",
                payload(5),
                operation_id="op-after-termination",
                source=fixture.source_ref,
                destination=fixture.destination_ref,
                at=1.2,
            )
        self.assertEqual(context.exception.code, ErrorCode.CONNECTION_TERMINATED)

    def test_completion_queue_has_hard_depth_cap(self) -> None:
        cq = CompletionQueue("cq-small", "worker-small", Limits(cq_depth=2, cq_max_bytes=4096))
        for index in range(2):
            cq.push(
                Completion(
                    cqe_id=f"cqe-{index}",
                    wr_uid=f"wr-{index}",
                    user_wr_id=index,
                    connection_id="conn-a",
                    qp_id="qp-a",
                    qp_generation=0,
                    local_qpn=1001,
                    remote_qpn=2001,
                    worker_id="worker-small",
                    cq_id="cq-small",
                    opcode="WRITE",
                    status="SUCCESS",
                    timestamp=float(index),
                )
            )
        with self.assertRaises(CompletionQueueOverflow):
            cq.push(
                Completion(
                    cqe_id="cqe-2",
                    wr_uid="wr-2",
                    user_wr_id=2,
                    connection_id="conn-a",
                    qp_id="qp-a",
                    qp_generation=0,
                    local_qpn=1001,
                    remote_qpn=2001,
                    worker_id="worker-small",
                    cq_id="cq-small",
                    opcode="WRITE",
                    status="SUCCESS",
                    timestamp=2.0,
                )
            )


if __name__ == "__main__":
    unittest.main()
