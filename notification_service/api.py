from __future__ import annotations

import base64
import binascii
import hmac
import json
import logging
import re
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import urlsplit

from .config import Config
from .dispatcher import WorkerPool
from .store import IdempotencyConflict, Store
from .validation import ValidationError, validate_headers, validate_method, validate_target

LOGGER = logging.getLogger(__name__)
IDEMPOTENCY_KEY_RE = re.compile(r"^[A-Za-z0-9._:-]{1,200}$")
DELIVERY_PATH_RE = re.compile(r"^/v1/deliveries/([0-9a-f-]{36})$")
RETRY_PATH_RE = re.compile(r"^/v1/deliveries/([0-9a-f-]{36})/retry$")


def _reject_json_constant(value: str) -> None:
    raise ValueError(f"non-standard JSON constant: {value}")


class NotificationServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, address: tuple[str, int], store: Store, workers: WorkerPool, config: Config):
        super().__init__(address, NotificationHandler)
        self.store = store
        self.workers = workers
        self.config = config


class NotificationHandler(BaseHTTPRequestHandler):
    server: NotificationServer
    protocol_version = "HTTP/1.1"

    def do_GET(self) -> None:
        path = urlsplit(self.path).path
        if path == "/health/live":
            self._json(HTTPStatus.OK, {"status": "ok"})
            return
        if path == "/health/ready":
            ready = self.server.store.ready()
            self._json(HTTPStatus.OK if ready else HTTPStatus.SERVICE_UNAVAILABLE, {"status": "ok" if ready else "unavailable"})
            return
        if path == "/metrics":
            if not self._authorized():
                return
            counts = self.server.store.counts()
            lines = [
                "# HELP notification_deliveries Number of deliveries by state.",
                "# TYPE notification_deliveries gauge",
            ]
            lines.extend(f'notification_deliveries{{state="{state}"}} {count}' for state, count in counts.items())
            self._bytes(HTTPStatus.OK, ("\n".join(lines) + "\n").encode(), "text/plain; version=0.0.4")
            return
        match = DELIVERY_PATH_RE.fullmatch(path)
        if match:
            if not self._authorized():
                return
            delivery = self.server.store.get(match.group(1))
            if delivery is None:
                self._error(HTTPStatus.NOT_FOUND, "delivery_not_found", "delivery was not found")
            else:
                self._json(HTTPStatus.OK, delivery.public_dict())
            return
        self._error(HTTPStatus.NOT_FOUND, "not_found", "route was not found")

    def do_POST(self) -> None:
        path = urlsplit(self.path).path
        if not self._authorized():
            return
        if path == "/v1/deliveries":
            self._create_delivery()
            return
        match = RETRY_PATH_RE.fullmatch(path)
        if match:
            delivery = self.server.store.get(match.group(1))
            if delivery is None:
                self._error(HTTPStatus.NOT_FOUND, "delivery_not_found", "delivery was not found")
            elif delivery.state != "dead_letter":
                self._error(HTTPStatus.CONFLICT, "invalid_state", "only dead-letter deliveries can be retried")
            else:
                self.server.store.retry_dead(delivery.id)
                self.server.workers.wake()
                self._json(HTTPStatus.ACCEPTED, {"id": delivery.id, "state": "pending"})
            return
        self._error(HTTPStatus.NOT_FOUND, "not_found", "route was not found")

    def _create_delivery(self) -> None:
        key = self.headers.get("Idempotency-Key", "")
        if not IDEMPOTENCY_KEY_RE.fullmatch(key):
            self._error(
                HTTPStatus.BAD_REQUEST,
                "invalid_idempotency_key",
                "Idempotency-Key must be 1-200 letters, digits, dots, underscores, colons, or hyphens",
            )
            return
        try:
            payload = self._read_json()
            target_url = validate_target(
                payload.get("url"),
                allow_http=self.server.config.allow_http_targets,
                allow_private=self.server.config.allow_private_targets,
            )
            method = validate_method(payload.get("method", "POST"))
            headers = validate_headers(payload.get("headers"))
            body = self._body(payload, headers)
            delivery, created = self.server.store.create(
                idempotency_key=key,
                target_url=target_url,
                method=method,
                headers=headers,
                body=body,
            )
        except RequestError as exc:
            self._error(exc.status, exc.code, str(exc))
            return
        except ValidationError as exc:
            self._error(HTTPStatus.BAD_REQUEST, "invalid_request", str(exc))
            return
        except IdempotencyConflict as exc:
            self._error(HTTPStatus.CONFLICT, "idempotency_conflict", str(exc))
            return
        self.server.workers.wake()
        self._json(HTTPStatus.ACCEPTED if created else HTTPStatus.OK, delivery.public_dict())

    def _read_json(self) -> dict[str, Any]:
        raw_length = self.headers.get("Content-Length")
        if raw_length is None:
            raise RequestError(HTTPStatus.LENGTH_REQUIRED, "length_required", "Content-Length is required")
        try:
            length = int(raw_length)
        except ValueError as exc:
            raise RequestError(HTTPStatus.BAD_REQUEST, "invalid_length", "Content-Length is invalid") from exc
        if length < 0 or length > self.server.config.max_request_bytes:
            raise RequestError(HTTPStatus.REQUEST_ENTITY_TOO_LARGE, "request_too_large", "request body is too large")
        raw = self.rfile.read(length)
        try:
            payload = json.loads(
                raw,
                parse_constant=_reject_json_constant,
            )
        except (json.JSONDecodeError, UnicodeDecodeError, ValueError) as exc:
            raise RequestError(HTTPStatus.BAD_REQUEST, "invalid_json", "request body must be valid JSON") from exc
        if not isinstance(payload, dict):
            raise RequestError(HTTPStatus.BAD_REQUEST, "invalid_json", "request body must be a JSON object")
        return payload

    @staticmethod
    def _body(payload: dict[str, Any], headers: dict[str, str]) -> bytes:
        has_json = "body" in payload
        has_base64 = "body_base64" in payload
        if has_json == has_base64:
            raise ValidationError("provide exactly one of body or body_base64")
        if has_base64:
            if not isinstance(payload["body_base64"], str):
                raise ValidationError("body_base64 must be a string")
            try:
                return base64.b64decode(payload["body_base64"], validate=True)
            except (binascii.Error, ValueError) as exc:
                raise ValidationError("body_base64 is invalid") from exc
        if not any(name.lower() == "content-type" for name in headers):
            headers["Content-Type"] = "application/json"
        try:
            return json.dumps(
                payload["body"], ensure_ascii=False, separators=(",", ":"), allow_nan=False
            ).encode("utf-8")
        except (TypeError, ValueError) as exc:
            raise ValidationError("body must be a valid JSON value") from exc

    def _authorized(self) -> bool:
        expected = self.server.config.api_token
        if expected is None:
            return True
        supplied = self.headers.get("Authorization", "")
        valid = hmac.compare_digest(supplied.encode(), f"Bearer {expected}".encode())
        if not valid:
            self._error(HTTPStatus.UNAUTHORIZED, "unauthorized", "a valid bearer token is required")
        return valid

    def _error(self, status: HTTPStatus, code: str, message: str) -> None:
        self._json(status, {"error": {"code": code, "message": message}})

    def _json(self, status: HTTPStatus, payload: object) -> None:
        self._bytes(status, json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8"), "application/json")

    def _bytes(self, status: HTTPStatus, body: bytes, content_type: str) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: object) -> None:
        LOGGER.info("api client=%s %s", self.client_address[0], format % args)


class RequestError(Exception):
    def __init__(self, status: HTTPStatus, code: str, message: str):
        super().__init__(message)
        self.status = status
        self.code = code
