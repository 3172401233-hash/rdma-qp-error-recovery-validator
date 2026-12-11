import unittest

from rdma_qp_recovery_validator.legacy import LegacyRdmaReplay
from rdma_qp_recovery_validator.models import ErrorCode, RdmaValidatorError, WrState
from rdma_qp_recovery_validator.recovery import RecoveryCoordinator
from rdma_qp_recovery_validator.scenario import DEFAULT_SEED, run_acceptance
from tests.factories import payload, setup_connection


class RecoveryCoordinatorTests(unittest.TestCase):
    def test_applied_before_reset_is_reconciled_without_retry(self) -> None:
        fixture = setup_connection(payload_length=16)
        guard = fixture.guard
        coordinator = RecoveryCoordinator(guard)
        wr = guard.post_write(
            "conn-a",
            payload(1),
            operation_id="op-applied",
            user_wr_id=11,
            source=fixture.source_ref,
            destination=fixture.destination_ref,
            at=0.01,
        )
        guard.execute_write(wr.wr_uid, at=0.02)

        coordinator.start("conn-a", at=0.10)
        coordinator.migrate(
            "conn-a",
            fixture.remote_identity,
            at=0.20,
            new_worker_id="worker-a-2",
            new_cq_id="cq-a-2",
        )
        result = coordinator.reconcile_and_retry("conn-a", {}, at=0.30)

        self.assertTrue(result.ok)
        self.assertEqual(len(result.reconciled), 1)
        self.assertEqual(result.reconciled[0].operation_id, "op-applied")
        operation = guard.operations.require("op-applied")
        self.assertEqual(operation.state, WrState.RECONCILED.value)
        self.assertEqual(operation.completion_count, 1)
        self.assertEqual(operation.remote_apply_count, 1)
        self.assertEqual(guard.work_requests.require(wr.wr_uid).state, WrState.RECONCILED.value)

    def test_missing_outcome_is_retried_once_on_new_generation(self) -> None:
        fixture = setup_connection(payload_length=16)
        guard = fixture.guard
        coordinator = RecoveryCoordinator(guard)
        old_wr = guard.post_write(
            "conn-a",
            payload(2),
            operation_id="op-missing",
            user_wr_id=12,
            source=fixture.source_ref,
            destination=fixture.destination_ref,
            at=0.01,
        )
        coordinator.start("conn-a", at=0.10)
        coordinator.migrate(
            "conn-a",
            fixture.remote_identity,
            at=0.20,
            new_worker_id="worker-a-2",
            new_cq_id="cq-a-2",
        )
        result = coordinator.reconcile_and_retry(
            "conn-a",
            {"op-missing": (fixture.source_ref, fixture.destination_ref)},
            at=0.30,
        )

        self.assertTrue(result.ok)
        self.assertEqual(len(result.retried_completed), 1)
        self.assertEqual(
            guard.work_requests.require(old_wr.wr_uid).state, WrState.SUPERSEDED.value
        )
        operation = guard.operations.require("op-missing")
        latest = guard.work_requests.require(operation.latest_wr_uid or "")
        self.assertEqual(latest.qp_generation, 1)
        self.assertEqual(operation.attempts, 2)
        self.assertEqual(operation.completion_count, 1)
        self.assertEqual(operation.remote_apply_count, 1)
        self.assertEqual(len(guard.remote_memory.write_ledger.registry), 1)

    def test_rebuild_after_deadline_is_rejected(self) -> None:
        fixture = setup_connection()
        guard = fixture.guard
        guard.begin_recovery("conn-a", at=0.0)
        with self.assertRaises(RdmaValidatorError) as context:
            guard.rebuild_qp("conn-a", fixture.remote_identity, at=3.0)
        self.assertEqual(context.exception.code, ErrorCode.RECOVERY_DEADLINE)


class DefaultScenarioTests(unittest.TestCase):
    def test_default_acceptance_all_checks_pass_without_extra_probe(self) -> None:
        report = run_acceptance(DEFAULT_SEED, include_real_probe=False)
        self.assertTrue(report["success"], msg=str(report["checks"]))
        self.assertEqual(report["summary"]["failed_check_count"], 0)
        self.assertLessEqual(report["summary"]["recovery_elapsed_s"], 2.0)
        self.assertTrue(report["invariants"]["ok"])
        self.assertGreaterEqual(report["performance"]["throughput_ratio"], 0.80)
        self.assertLessEqual(report["performance"]["p99_ratio"], 1.15)

    def test_legacy_replay_reproduces_all_symptoms(self) -> None:
        replay = LegacyRdmaReplay(DEFAULT_SEED).run()
        self.assertTrue(replay["reproduced"], msg=repr(replay["symptoms"]))
        symptoms = replay["symptoms"]
        self.assertGreaterEqual(symptoms["cross_tenant_write"], 2)
        self.assertGreaterEqual(symptoms["cross_tenant_read"], 1)
        self.assertGreaterEqual(symptoms["stale_cqe_completes_new_request"], 1)
        self.assertGreaterEqual(symptoms["duplicate_remote_write"], 1)
        self.assertGreaterEqual(symptoms["duplicate_completion"], 1)
        self.assertGreaterEqual(symptoms["silent_lost_write"], 1)
        self.assertGreaterEqual(symptoms["old_work_consumed_after_failure"], 1)


if __name__ == "__main__":
    unittest.main()
