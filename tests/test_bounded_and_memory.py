import unittest

from rdma_qp_recovery_validator.bounded import BoundedRegistry, BoundedRing, LimitExceeded
from rdma_qp_recovery_validator.models import ErrorCode, StaleBindingError
from tests.factories import make_guard, payload


class BoundedContainerTests(unittest.TestCase):
    def test_registry_enforces_entries_and_bytes(self) -> None:
        registry = BoundedRegistry(
            "test", max_entries=2, max_bytes=100, size_fn=lambda value: len(value) + 1
        )
        registry.add("a", "aa")  # size 3
        registry.add("b", "bbb")  # size 4
        with self.assertRaises(LimitExceeded):
            registry.add("c", "cccc")
        self.assertEqual(len(registry), 2)
        self.assertTrue(registry.snapshot()["within_budget"])

    def test_ring_evicts_oldest(self) -> None:
        ring = BoundedRing("ring", max_entries=2)
        ring.add("a")
        ring.add("b")
        ring.add("c")
        self.assertEqual(ring.list(), ["b", "c"])
        self.assertEqual(ring.evicted, 1)


class MemoryRegistryFencingTests(unittest.TestCase):
    def test_recycled_key_is_tenant_and_version_fenced(self) -> None:
        guard = make_guard()
        old = guard.remote_memory.register("tenant-a", "mr-shared", 4096)
        old_ref = old.ref(old.iova, 16)
        guard.remote_memory.deregister("tenant-a", "mr-shared", expected_version=1)

        reused = guard.remote_memory.register("tenant-b", "mr-other", 4096)
        self.assertEqual(reused.lkey, old.lkey)
        self.assertEqual(reused.rkey, old.rkey)
        self.assertNotEqual(reused.tenant_id, old.tenant_id)
        reused.backing[:16] = b"B_TENANT_SECRET!"

        with self.assertRaises(StaleBindingError) as context:
            guard.remote_memory.perform_write(
                old_ref,
                payload(1),
                connection_id="conn-a",
                operation_id="old-op",
                receipt_id="rcpt-old",
                at=1.0,
            )
        self.assertEqual(context.exception.code, ErrorCode.RKEY_REUSED_CROSS_TENANT)
        self.assertEqual(bytes(reused.backing[:16]), b"B_TENANT_SECRET!")
        self.assertEqual(guard.remote_memory.cross_tenant_denials, 1)

        replacement = guard.remote_memory.register(
            "tenant-a",
            "mr-shared",
            4096,
            version=2,
            iova=old.iova,
            preserve_backing=old.backing,
        )
        new_ref = replacement.ref(replacement.iova, 16)
        receipt, duplicate = guard.remote_memory.perform_write(
            new_ref,
            payload(2),
            connection_id="conn-a",
            operation_id="new-op",
            receipt_id="rcpt-new",
            at=2.0,
        )
        self.assertFalse(duplicate)
        self.assertEqual(receipt.version, 2)
        self.assertEqual(bytes(replacement.backing[:16]), payload(2))

    def test_interval_and_permission_checks(self) -> None:
        guard = make_guard()
        read_only = guard.remote_memory.register(
            "tenant-a", "mr-read-only", 64, access="r"
        )
        bad_ref = read_only.ref(read_only.iova + 32, 64)
        with self.assertRaises(StaleBindingError) as range_error:
            guard.remote_memory.validate_ref(bad_ref, "read", "rkey")
        self.assertEqual(range_error.exception.code, ErrorCode.MR_RANGE_VIOLATION)

        write_ref = read_only.ref(read_only.iova, 16)
        with self.assertRaises(StaleBindingError) as permission_error:
            guard.remote_memory.validate_ref(write_ref, "write", "rkey")
        self.assertEqual(permission_error.exception.code, ErrorCode.MR_PERMISSION_DENIED)

    def test_write_ledger_is_idempotent_and_rejects_payload_change(self) -> None:
        guard = make_guard()
        region = guard.remote_memory.register("tenant-a", "mr-ledger", 256)
        ref = region.ref(region.iova, 16)
        first, duplicate_first = guard.remote_memory.perform_write(
            ref, payload(1), connection_id="c1", operation_id="op",
            receipt_id="r1", at=0.0,
        )
        second, duplicate_second = guard.remote_memory.perform_write(
            ref, payload(1), connection_id="c1", operation_id="op",
            receipt_id="r2", at=1.0,
        )
        self.assertFalse(duplicate_first)
        self.assertTrue(duplicate_second)
        self.assertEqual(first.receipt_id, second.receipt_id)
        self.assertEqual(len(guard.remote_memory.write_ledger.registry), 1)
        with self.assertRaises(Exception):
            guard.remote_memory.perform_write(
                ref, payload(2), connection_id="c1", operation_id="op",
                receipt_id="r3", at=2.0,
            )

    def test_memory_registry_hard_cap_rejects_new_region(self) -> None:
        guard = make_guard(memory_registry_max_entries=1, memory_registry_max_bytes=64 * 1024)
        guard.local_memory.register("tenant-a", "mr-one", 64)
        with self.assertRaises(LimitExceeded):
            guard.local_memory.register("tenant-b", "mr-two", 64)


if __name__ == "__main__":
    unittest.main()
