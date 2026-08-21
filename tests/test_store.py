from __future__ import annotations

import os
import tempfile
import unittest

from notification_service.store import IdempotencyConflict, Store


class StoreTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)
        self.store = Store(os.path.join(self.temp_dir.name, "test.db"))
        self.store.initialize()

    def create(self, key: str = "event-1", body: bytes = b"{}"):
        return self.store.create(
            idempotency_key=key,
            target_url="https://example.com/hook",
            method="POST",
            headers={"Content-Type": "application/json"},
            body=body,
            now=100.0,
        )

    def test_same_idempotency_key_returns_original_delivery(self) -> None:
        first, first_created = self.create()
        second, second_created = self.create()

        self.assertTrue(first_created)
        self.assertFalse(second_created)
        self.assertEqual(first.id, second.id)
        self.assertEqual(self.store.counts()["pending"], 1)

    def test_idempotency_key_reuse_with_different_payload_conflicts(self) -> None:
        self.create(body=b'{"version":1}')
        with self.assertRaises(IdempotencyConflict):
            self.create(body=b'{"version":2}')

    def test_expired_lease_is_reclaimed_and_stale_owner_cannot_finish(self) -> None:
        created, _ = self.create()
        first_claim = self.store.claim(now=100.0, lease_seconds=10.0)
        self.assertEqual(first_claim.id, created.id)

        second_claim = self.store.claim(now=111.0, lease_seconds=10.0)
        self.assertEqual(second_claim.id, created.id)
        self.assertEqual(second_claim.attempt_count, 2)
        self.assertFalse(self.store.mark_succeeded(first_claim, status=200, now=112.0))
        self.assertTrue(self.store.mark_succeeded(second_claim, status=200, now=112.0))


if __name__ == "__main__":
    unittest.main()

