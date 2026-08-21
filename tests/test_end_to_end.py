from __future__ import annotations

import json
import os
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from notification_service.api import NotificationServer
from notification_service.config import Config
from notification_service.dispatcher import HttpDispatcher, WorkerPool
from notification_service.store import Store


class TargetHandler(BaseHTTPRequestHandler):
    responses: list[int] = []
    requests: list[dict[str, object]] = []
    lock = threading.Lock()

    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length)
        with self.lock:
            status = self.responses.pop(0) if self.responses else 204
            self.requests.append(
                {
                    "body": body,
                    "notification_id": self.headers.get("X-Notification-Id"),
                    "idempotency_key": self.headers.get("Idempotency-Key"),
                }
            )
        self.send_response(status)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, format: str, *args: object) -> None:
        pass


class EndToEndTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)
        TargetHandler.responses = []
        TargetHandler.requests = []
        self.target = ThreadingHTTPServer(("127.0.0.1", 0), TargetHandler)
        self.target_thread = threading.Thread(target=self.target.serve_forever, daemon=True)
        self.target_thread.start()

        self.config = Config(
            db_path=os.path.join(self.temp_dir.name, "test.db"),
            api_token="test-token",
            worker_count=1,
            request_timeout_seconds=1,
            lease_seconds=2,
            poll_interval_seconds=0.01,
            max_attempts=4,
            base_retry_seconds=0.01,
            max_retry_seconds=0.02,
            allow_http_targets=True,
            allow_private_targets=True,
        )
        self.store = Store(self.config.db_path)
        self.store.initialize()
        self.workers = WorkerPool(self.store, HttpDispatcher(self.config), self.config)
        self.api = NotificationServer(("127.0.0.1", 0), self.store, self.workers, self.config)
        self.api_thread = threading.Thread(target=self.api.serve_forever, daemon=True)
        self.workers.start()
        self.api_thread.start()

    def tearDown(self) -> None:
        self.api.shutdown()
        self.api.server_close()
        self.workers.stop()
        self.target.shutdown()
        self.target.server_close()

    @property
    def target_url(self) -> str:
        return f"http://127.0.0.1:{self.target.server_port}/hook"

    @property
    def api_url(self) -> str:
        return f"http://127.0.0.1:{self.api.server_port}"

    def request(self, method: str, path: str, *, payload=None, key: str | None = None):
        data = None if payload is None else json.dumps(payload).encode()
        headers = {"Authorization": "Bearer test-token"}
        if data is not None:
            headers["Content-Type"] = "application/json"
        if key is not None:
            headers["Idempotency-Key"] = key
        request = urllib.request.Request(self.api_url + path, data=data, headers=headers, method=method)
        try:
            response = urllib.request.urlopen(request, timeout=2)
        except urllib.error.HTTPError as exc:
            response = exc
        with response:
            return response.status, json.loads(response.read())

    def wait_for_state(self, delivery_id: str, expected: str) -> dict[str, object]:
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            status, delivery = self.request("GET", f"/v1/deliveries/{delivery_id}")
            self.assertEqual(status, 200)
            if delivery["state"] == expected:
                return delivery
            time.sleep(0.01)
        self.fail(f"delivery did not reach {expected}")

    def test_retry_then_success_with_stable_downstream_id(self) -> None:
        TargetHandler.responses = [503, 429, 204]
        status, delivery = self.request(
            "POST",
            "/v1/deliveries",
            key="order-paid-123",
            payload={"url": self.target_url, "body": {"order_id": 123}},
        )
        self.assertEqual(status, 202)

        result = self.wait_for_state(delivery["id"], "succeeded")
        self.assertEqual(result["attempt_count"], 3)
        self.assertEqual(result["last_status"], 204)
        self.assertEqual(len(TargetHandler.requests), 3)
        downstream_ids = {item["notification_id"] for item in TargetHandler.requests}
        self.assertEqual(downstream_ids, {delivery["id"]})
        self.assertEqual(
            {item["idempotency_key"] for item in TargetHandler.requests},
            {delivery["id"]},
        )

    def test_permanent_failure_can_be_manually_retried(self) -> None:
        TargetHandler.responses = [400, 204]
        _, delivery = self.request(
            "POST",
            "/v1/deliveries",
            key="crm-update-1",
            payload={"url": self.target_url, "body": {"contact": "c-1"}},
        )
        failed = self.wait_for_state(delivery["id"], "dead_letter")
        self.assertEqual(failed["attempt_count"], 1)
        self.assertEqual(failed["last_status"], 400)

        status, retried = self.request("POST", f"/v1/deliveries/{delivery['id']}/retry")
        self.assertEqual(status, 202)
        self.assertEqual(retried["state"], "pending")
        succeeded = self.wait_for_state(delivery["id"], "succeeded")
        self.assertEqual(succeeded["attempt_count"], 2)

    def test_idempotent_submit_and_conflict(self) -> None:
        payload = {"url": self.target_url, "body": {"event": 1}}
        first_status, first = self.request("POST", "/v1/deliveries", key="same-key", payload=payload)
        second_status, second = self.request("POST", "/v1/deliveries", key="same-key", payload=payload)
        conflict_status, conflict = self.request(
            "POST",
            "/v1/deliveries",
            key="same-key",
            payload={"url": self.target_url, "body": {"event": 2}},
        )
        self.assertEqual(first_status, 202)
        self.assertEqual(second_status, 200)
        self.assertEqual(first["id"], second["id"])
        self.assertEqual(conflict_status, 409)
        self.assertEqual(conflict["error"]["code"], "idempotency_conflict")

    def test_authentication_is_required(self) -> None:
        request = urllib.request.Request(self.api_url + "/metrics")
        with self.assertRaises(urllib.error.HTTPError) as raised:
            urllib.request.urlopen(request, timeout=2)
        self.assertEqual(raised.exception.code, 401)
        raised.exception.close()


if __name__ == "__main__":
    unittest.main()
