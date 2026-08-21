from __future__ import annotations

import email.utils
import logging
import random
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Callable
from datetime import datetime, timezone

from .config import Config
from .models import AttemptResult, Delivery
from .store import Store
from .validation import ValidationError, validate_target

LOGGER = logging.getLogger(__name__)
RETRYABLE_STATUSES = {408, 425, 429}


class NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):  # noqa: ANN001
        return None


class HttpDispatcher:
    def __init__(self, config: Config):
        self.config = config
        self.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirectHandler())

    def deliver(self, delivery: Delivery) -> AttemptResult:
        try:
            validate_target(
                delivery.target_url,
                allow_http=self.config.allow_http_targets,
                allow_private=self.config.allow_private_targets,
            )
        except ValidationError as exc:
            return AttemptResult(success=False, retryable=False, error=f"target validation failed: {exc}")

        headers = dict(delivery.headers)
        headers.setdefault("User-Agent", "reliable-notification-service/0.1")
        headers["X-Notification-Id"] = delivery.id
        headers.setdefault("Idempotency-Key", delivery.id)
        request = urllib.request.Request(
            delivery.target_url,
            data=delivery.body,
            headers=headers,
            method=delivery.method,
        )
        try:
            with self.opener.open(request, timeout=self.config.request_timeout_seconds) as response:
                response.read(65_536)
                status = response.status
                if 200 <= status < 300:
                    return AttemptResult(success=True, retryable=False, status=status)
                return self._http_failure(status, response.headers)
        except urllib.error.HTTPError as exc:
            try:
                exc.read(65_536)
                return self._http_failure(exc.code, exc.headers)
            finally:
                exc.close()
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            return AttemptResult(
                success=False,
                retryable=True,
                error=f"{type(exc).__name__}: {str(exc)[:500]}",
            )

    def _http_failure(self, status: int, headers) -> AttemptResult:  # noqa: ANN001
        retryable = status in RETRYABLE_STATUSES or 500 <= status < 600
        return AttemptResult(
            success=False,
            retryable=retryable,
            status=status,
            error=f"target returned HTTP {status}",
            retry_after_seconds=self._retry_after(headers.get("Retry-After")) if retryable else None,
        )

    @staticmethod
    def _retry_after(value: str | None) -> float | None:
        if not value:
            return None
        try:
            return max(0.0, float(value))
        except ValueError:
            try:
                parsed = email.utils.parsedate_to_datetime(value)
                if parsed.tzinfo is None:
                    parsed = parsed.replace(tzinfo=timezone.utc)
                return max(0.0, (parsed - datetime.now(timezone.utc)).total_seconds())
            except (TypeError, ValueError, OverflowError):
                return None


class WorkerPool:
    def __init__(
        self,
        store: Store,
        dispatcher: HttpDispatcher,
        config: Config,
        *,
        clock: Callable[[], float] = time.time,
        random_source: Callable[[], float] = random.random,
    ):
        self.store = store
        self.dispatcher = dispatcher
        self.config = config
        self.clock = clock
        self.random_source = random_source
        self.stop_event = threading.Event()
        self.wake_event = threading.Event()
        self.threads: list[threading.Thread] = []

    def start(self) -> None:
        for index in range(self.config.worker_count):
            thread = threading.Thread(target=self._run, name=f"delivery-worker-{index + 1}", daemon=True)
            thread.start()
            self.threads.append(thread)

    def stop(self) -> None:
        self.stop_event.set()
        self.wake_event.set()
        for thread in self.threads:
            thread.join(timeout=self.config.request_timeout_seconds + 1)

    def wake(self) -> None:
        self.wake_event.set()

    def run_once(self) -> bool:
        now = self.clock()
        delivery = self.store.claim(now=now, lease_seconds=self.config.lease_seconds)
        if delivery is None:
            return False
        try:
            result = self.dispatcher.deliver(delivery)
        except Exception as exc:
            LOGGER.exception("unexpected dispatcher failure id=%s", delivery.id)
            result = AttemptResult(
                success=False,
                retryable=True,
                error=f"unexpected dispatcher error: {type(exc).__name__}: {str(exc)[:500]}",
            )
        finished_at = self.clock()
        if result.success:
            self.store.mark_succeeded(delivery, status=result.status or 200, now=finished_at)
            LOGGER.info("delivery succeeded id=%s attempt=%d status=%s", delivery.id, delivery.attempt_count, result.status)
            return True

        if result.retryable and delivery.cycle_attempt_count < self.config.max_attempts:
            delay = self._backoff(delivery.cycle_attempt_count)
            if result.retry_after_seconds is not None:
                delay = max(delay, min(result.retry_after_seconds, self.config.max_retry_seconds))
            self.store.mark_retry(
                delivery,
                next_attempt_at=finished_at + delay,
                status=result.status,
                error=result.error,
                now=finished_at,
            )
            LOGGER.warning(
                "delivery scheduled for retry id=%s attempt=%d delay=%.2f error=%s",
                delivery.id,
                delivery.attempt_count,
                delay,
                result.error,
            )
        else:
            reason = result.error or "delivery failed"
            if result.retryable:
                reason = f"max attempts reached: {reason}"
            self.store.mark_dead(
                delivery,
                status=result.status,
                error=reason,
                now=finished_at,
            )
            LOGGER.error("delivery moved to dead letter id=%s attempt=%d error=%s", delivery.id, delivery.attempt_count, reason)
        return True

    def _backoff(self, attempt_count: int) -> float:
        ceiling = min(
            self.config.max_retry_seconds,
            self.config.base_retry_seconds * (2 ** max(0, attempt_count - 1)),
        )
        return self.random_source() * ceiling

    def _run(self) -> None:
        while not self.stop_event.is_set():
            try:
                worked = self.run_once()
            except Exception:
                LOGGER.exception("delivery worker loop failed")
                worked = False
            if not worked:
                self.wake_event.wait(self.config.poll_interval_seconds)
                self.wake_event.clear()
