from __future__ import annotations

import os
import tempfile
import unittest

from notification_service.config import Config
from notification_service.dispatcher import WorkerPool
from notification_service.models import AttemptResult
from notification_service.store import Store


class FakeDispatcher:
    def __init__(self, result: AttemptResult):
        self.result = result

    def deliver(self, _delivery):
        return self.result


class WorkerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)
        self.store = Store(os.path.join(self.temp_dir.name, "test.db"))
        self.store.initialize()
        self.delivery, _ = self.store.create(
            idempotency_key="event-1",
            target_url="https://example.com/hook",
            method="POST",
            headers={},
            body=b"{}",
            now=100.0,
        )
        self.config = Config(
            db_path=self.store.path,
            worker_count=1,
            request_timeout_seconds=1,
            lease_seconds=2,
            max_attempts=3,
            base_retry_seconds=1,
            max_retry_seconds=5,
        )

    def test_retry_budget_ends_in_dead_letter(self) -> None:
        dispatcher = FakeDispatcher(AttemptResult(False, True, status=503, error="unavailable"))
        worker = WorkerPool(
            self.store,
            dispatcher,
            self.config,
            clock=lambda: 100.0,
            random_source=lambda: 0.0,
        )

        self.assertTrue(worker.run_once())
        self.assertTrue(worker.run_once())
        self.assertTrue(worker.run_once())

        result = self.store.get(self.delivery.id)
        self.assertEqual(result.state, "dead_letter")
        self.assertEqual(result.attempt_count, 3)
        self.assertEqual(result.cycle_attempt_count, 3)
        self.assertIn("max attempts reached", result.last_error)

    def test_retry_after_is_honored_but_capped(self) -> None:
        dispatcher = FakeDispatcher(
            AttemptResult(False, True, status=429, error="limited", retry_after_seconds=60)
        )
        worker = WorkerPool(
            self.store,
            dispatcher,
            self.config,
            clock=lambda: 100.0,
            random_source=lambda: 0.0,
        )

        worker.run_once()

        result = self.store.get(self.delivery.id)
        self.assertEqual(result.state, "pending")
        self.assertEqual(result.next_attempt_at, 105.0)


if __name__ == "__main__":
    unittest.main()
