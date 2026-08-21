from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True, slots=True)
class Delivery:
    id: str
    idempotency_key: str
    payload_fingerprint: str
    target_url: str
    method: str
    headers: dict[str, str]
    body: bytes
    state: str
    attempt_count: int
    cycle_attempt_count: int
    next_attempt_at: float
    lease_token: str | None
    lease_expires_at: float | None
    created_at: float
    updated_at: float
    delivered_at: float | None
    last_status: int | None
    last_error: str | None

    def public_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "idempotency_key": self.idempotency_key,
            "target_url": self.target_url,
            "method": self.method,
            "state": self.state,
            "attempt_count": self.attempt_count,
            "cycle_attempt_count": self.cycle_attempt_count,
            "next_attempt_at": self.next_attempt_at if self.state == "pending" else None,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "delivered_at": self.delivered_at,
            "last_status": self.last_status,
            "last_error": self.last_error,
        }


@dataclass(frozen=True, slots=True)
class AttemptResult:
    success: bool
    retryable: bool
    status: int | None = None
    error: str | None = None
    retry_after_seconds: float | None = None
