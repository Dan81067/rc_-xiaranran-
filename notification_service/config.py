from __future__ import annotations

import os
from dataclasses import dataclass


def _bool_env(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True, slots=True)
class Config:
    host: str = "127.0.0.1"
    port: int = 8080
    db_path: str = "data/notifications.db"
    api_token: str | None = None
    worker_count: int = 2
    request_timeout_seconds: float = 10.0
    lease_seconds: float = 30.0
    poll_interval_seconds: float = 0.5
    max_attempts: int = 8
    base_retry_seconds: float = 1.0
    max_retry_seconds: float = 300.0
    max_request_bytes: int = 1_048_576
    allow_http_targets: bool = False
    allow_private_targets: bool = False

    @classmethod
    def from_env(cls) -> "Config":
        return cls(
            host=os.getenv("NOTIFICATION_HOST", "127.0.0.1"),
            port=int(os.getenv("NOTIFICATION_PORT", "8080")),
            db_path=os.getenv("NOTIFICATION_DB_PATH", "data/notifications.db"),
            api_token=os.getenv("NOTIFICATION_API_TOKEN") or None,
            worker_count=int(os.getenv("NOTIFICATION_WORKERS", "2")),
            request_timeout_seconds=float(os.getenv("NOTIFICATION_REQUEST_TIMEOUT", "10")),
            lease_seconds=float(os.getenv("NOTIFICATION_LEASE_SECONDS", "30")),
            poll_interval_seconds=float(os.getenv("NOTIFICATION_POLL_INTERVAL", "0.5")),
            max_attempts=int(os.getenv("NOTIFICATION_MAX_ATTEMPTS", "8")),
            base_retry_seconds=float(os.getenv("NOTIFICATION_BASE_RETRY", "1")),
            max_retry_seconds=float(os.getenv("NOTIFICATION_MAX_RETRY", "300")),
            max_request_bytes=int(os.getenv("NOTIFICATION_MAX_REQUEST_BYTES", "1048576")),
            allow_http_targets=_bool_env("NOTIFICATION_ALLOW_HTTP_TARGETS", False),
            allow_private_targets=_bool_env("NOTIFICATION_ALLOW_PRIVATE_TARGETS", False),
        )

    def validate(self) -> None:
        if not (1 <= self.port <= 65535):
            raise ValueError("NOTIFICATION_PORT must be between 1 and 65535")
        if self.worker_count < 1:
            raise ValueError("NOTIFICATION_WORKERS must be at least 1")
        if self.max_attempts < 1:
            raise ValueError("NOTIFICATION_MAX_ATTEMPTS must be at least 1")
        if self.request_timeout_seconds <= 0:
            raise ValueError("NOTIFICATION_REQUEST_TIMEOUT must be positive")
        if self.lease_seconds <= self.request_timeout_seconds:
            raise ValueError("NOTIFICATION_LEASE_SECONDS must exceed request timeout")
        if self.base_retry_seconds <= 0 or self.max_retry_seconds < self.base_retry_seconds:
            raise ValueError("retry bounds are invalid")
        if self.max_request_bytes < 1:
            raise ValueError("NOTIFICATION_MAX_REQUEST_BYTES must be positive")

