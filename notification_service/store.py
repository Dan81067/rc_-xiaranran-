from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager

from .models import Delivery


class IdempotencyConflict(Exception):
    pass


class Store:
    def __init__(self, path: str):
        self.path = path

    @contextmanager
    def _connection(self) -> Iterator[sqlite3.Connection]:
        connection = sqlite3.connect(self.path, timeout=5, isolation_level=None)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA busy_timeout = 5000")
        try:
            yield connection
        finally:
            connection.close()

    def initialize(self) -> None:
        directory = os.path.dirname(os.path.abspath(self.path))
        os.makedirs(directory, exist_ok=True)
        with self._connection() as connection:
            connection.execute("PRAGMA journal_mode = WAL")
            connection.execute("PRAGMA synchronous = FULL")
            connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS deliveries (
                    id TEXT PRIMARY KEY,
                    idempotency_key TEXT NOT NULL UNIQUE,
                    payload_fingerprint TEXT NOT NULL,
                    target_url TEXT NOT NULL,
                    method TEXT NOT NULL,
                    headers_json TEXT NOT NULL,
                    body BLOB NOT NULL,
                    state TEXT NOT NULL CHECK (state IN ('pending', 'in_progress', 'succeeded', 'dead_letter')),
                    attempt_count INTEGER NOT NULL DEFAULT 0,
                    cycle_attempt_count INTEGER NOT NULL DEFAULT 0,
                    next_attempt_at REAL NOT NULL,
                    lease_token TEXT,
                    lease_expires_at REAL,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    delivered_at REAL,
                    last_status INTEGER,
                    last_error TEXT
                );
                CREATE INDEX IF NOT EXISTS idx_deliveries_claim
                    ON deliveries(state, next_attempt_at, lease_expires_at);
                """
            )
            columns = {row["name"] for row in connection.execute("PRAGMA table_info(deliveries)")}
            if "cycle_attempt_count" not in columns:
                connection.execute(
                    "ALTER TABLE deliveries ADD COLUMN cycle_attempt_count INTEGER NOT NULL DEFAULT 0"
                )

    @staticmethod
    def fingerprint(target_url: str, method: str, headers: dict[str, str], body: bytes) -> str:
        canonical = json.dumps(
            {"url": target_url, "method": method, "headers": headers},
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        return hashlib.sha256(canonical + b"\0" + body).hexdigest()

    def create(
        self,
        *,
        idempotency_key: str,
        target_url: str,
        method: str,
        headers: dict[str, str],
        body: bytes,
        now: float | None = None,
    ) -> tuple[Delivery, bool]:
        now = time.time() if now is None else now
        fingerprint = self.fingerprint(target_url, method, headers, body)
        delivery_id = str(uuid.uuid4())
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                existing = connection.execute(
                    "SELECT * FROM deliveries WHERE idempotency_key = ?", (idempotency_key,)
                ).fetchone()
                if existing is not None:
                    if existing["payload_fingerprint"] != fingerprint:
                        raise IdempotencyConflict("idempotency key was already used with a different request")
                    connection.commit()
                    return self._row(existing), False
                connection.execute(
                    """
                    INSERT INTO deliveries (
                        id, idempotency_key, payload_fingerprint, target_url, method,
                        headers_json, body, state, next_attempt_at, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?, ?)
                    """,
                    (
                        delivery_id,
                        idempotency_key,
                        fingerprint,
                        target_url,
                        method,
                        json.dumps(headers, sort_keys=True),
                        body,
                        now,
                        now,
                        now,
                    ),
                )
                row = connection.execute("SELECT * FROM deliveries WHERE id = ?", (delivery_id,)).fetchone()
                connection.commit()
                return self._row(row), True
            except BaseException:
                connection.rollback()
                raise

    def get(self, delivery_id: str) -> Delivery | None:
        with self._connection() as connection:
            row = connection.execute("SELECT * FROM deliveries WHERE id = ?", (delivery_id,)).fetchone()
        return self._row(row) if row is not None else None

    def claim(self, *, now: float, lease_seconds: float) -> Delivery | None:
        token = str(uuid.uuid4())
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                row = connection.execute(
                    """
                    SELECT id FROM deliveries
                    WHERE (state = 'pending' AND next_attempt_at <= ?)
                       OR (state = 'in_progress' AND lease_expires_at <= ?)
                    ORDER BY next_attempt_at, created_at
                    LIMIT 1
                    """,
                    (now, now),
                ).fetchone()
                if row is None:
                    connection.commit()
                    return None
                connection.execute(
                    """
                    UPDATE deliveries
                    SET state = 'in_progress', attempt_count = attempt_count + 1,
                        cycle_attempt_count = cycle_attempt_count + 1,
                        lease_token = ?, lease_expires_at = ?, updated_at = ?
                    WHERE id = ?
                    """,
                    (token, now + lease_seconds, now, row["id"]),
                )
                claimed = connection.execute("SELECT * FROM deliveries WHERE id = ?", (row["id"],)).fetchone()
                connection.commit()
                return self._row(claimed)
            except BaseException:
                connection.rollback()
                raise

    def mark_succeeded(self, delivery: Delivery, *, status: int, now: float) -> bool:
        with self._connection() as connection:
            cursor = connection.execute(
                """
                UPDATE deliveries
                SET state = 'succeeded', delivered_at = ?, updated_at = ?, last_status = ?,
                    last_error = NULL, lease_token = NULL, lease_expires_at = NULL
                WHERE id = ? AND state = 'in_progress' AND lease_token = ?
                """,
                (now, now, status, delivery.id, delivery.lease_token),
            )
            return cursor.rowcount == 1

    def mark_retry(
        self,
        delivery: Delivery,
        *,
        next_attempt_at: float,
        status: int | None,
        error: str | None,
        now: float,
    ) -> bool:
        with self._connection() as connection:
            cursor = connection.execute(
                """
                UPDATE deliveries
                SET state = 'pending', next_attempt_at = ?, updated_at = ?, last_status = ?,
                    last_error = ?, lease_token = NULL, lease_expires_at = NULL
                WHERE id = ? AND state = 'in_progress' AND lease_token = ?
                """,
                (next_attempt_at, now, status, error, delivery.id, delivery.lease_token),
            )
            return cursor.rowcount == 1

    def mark_dead(
        self,
        delivery: Delivery,
        *,
        status: int | None,
        error: str | None,
        now: float,
    ) -> bool:
        with self._connection() as connection:
            cursor = connection.execute(
                """
                UPDATE deliveries
                SET state = 'dead_letter', updated_at = ?, last_status = ?, last_error = ?,
                    lease_token = NULL, lease_expires_at = NULL
                WHERE id = ? AND state = 'in_progress' AND lease_token = ?
                """,
                (now, status, error, delivery.id, delivery.lease_token),
            )
            return cursor.rowcount == 1

    def retry_dead(self, delivery_id: str, *, now: float | None = None) -> bool:
        now = time.time() if now is None else now
        with self._connection() as connection:
            cursor = connection.execute(
                """
                UPDATE deliveries
                SET state = 'pending', next_attempt_at = ?, updated_at = ?,
                    last_status = NULL, last_error = NULL, cycle_attempt_count = 0
                WHERE id = ? AND state = 'dead_letter'
                """,
                (now, now, delivery_id),
            )
            return cursor.rowcount == 1

    def counts(self) -> dict[str, int]:
        result = {"pending": 0, "in_progress": 0, "succeeded": 0, "dead_letter": 0}
        with self._connection() as connection:
            rows = connection.execute("SELECT state, COUNT(*) AS count FROM deliveries GROUP BY state")
            for row in rows:
                result[row["state"]] = row["count"]
        return result

    def ready(self) -> bool:
        try:
            with self._connection() as connection:
                connection.execute("SELECT 1").fetchone()
            return True
        except sqlite3.Error:
            return False

    @staticmethod
    def _row(row: sqlite3.Row) -> Delivery:
        return Delivery(
            id=row["id"],
            idempotency_key=row["idempotency_key"],
            payload_fingerprint=row["payload_fingerprint"],
            target_url=row["target_url"],
            method=row["method"],
            headers=json.loads(row["headers_json"]),
            body=bytes(row["body"]),
            state=row["state"],
            attempt_count=row["attempt_count"],
            cycle_attempt_count=row["cycle_attempt_count"],
            next_attempt_at=row["next_attempt_at"],
            lease_token=row["lease_token"],
            lease_expires_at=row["lease_expires_at"],
            created_at=row["created_at"],
            updated_at=row["updated_at"],
            delivered_at=row["delivered_at"],
            last_status=row["last_status"],
            last_error=row["last_error"],
        )
