from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import time
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg

from vaulkey.models import AuditEvent, IdempotencyRecord, IdempotencyState, ResponseEnvelope
from vaulkey.store.base import IdempotencyStore


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS idempotency_keys (
  fingerprint TEXT PRIMARY KEY,
  key TEXT NOT NULL,
  method TEXT NOT NULL,
  path TEXT NOT NULL,
  body_sha256 TEXT NOT NULL,
  state TEXT NOT NULL,
  status_code INTEGER,
  response_headers JSONB,
  response_body BYTEA,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  expires_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_idempotency_keys_key ON idempotency_keys(key);
CREATE INDEX IF NOT EXISTS idx_idempotency_keys_state ON idempotency_keys(state);
CREATE INDEX IF NOT EXISTS idx_idempotency_keys_path ON idempotency_keys(path);

CREATE TABLE IF NOT EXISTS idempotency_events (
  id BIGSERIAL PRIMARY KEY,
  key TEXT NOT NULL,
  fingerprint TEXT NOT NULL,
  event_type TEXT NOT NULL,
  state TEXT,
  metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_idempotency_events_key ON idempotency_events(key);
CREATE INDEX IF NOT EXISTS idx_idempotency_events_fingerprint ON idempotency_events(fingerprint);
"""


class PostgreSQLStore(IdempotencyStore):
    def __init__(self, database_url: str, poll_interval_seconds: float = 0.05) -> None:
        self.database_url = database_url
        self.poll_interval_seconds = poll_interval_seconds
        self.pool: asyncpg.Pool | None = None
        self._lock_connections: dict[str, asyncpg.Connection] = {}

    async def initialize(self) -> None:
        self.pool = await asyncpg.create_pool(self.database_url, min_size=1, max_size=10)
        async with self.pool.acquire() as conn:
            await conn.execute(SCHEMA_SQL)

    async def close(self) -> None:
        for token, conn in list(self._lock_connections.items()):
            self._lock_connections.pop(token, None)
            if self.pool is not None:
                await conn.execute("SELECT pg_advisory_unlock_all()")
                await self.pool.release(conn)
        if self.pool is not None:
            await self.pool.close()

    async def get_record(self, fingerprint: str) -> IdempotencyRecord | None:
        assert self.pool is not None
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT * FROM idempotency_keys WHERE fingerprint = $1 AND expires_at > now()",
                fingerprint,
            )
        return self._row_to_record(row) if row else None

    async def create_processing(
        self,
        *,
        key: str,
        fingerprint: str,
        method: str,
        path: str,
        body_sha256: str,
        ttl_seconds: int,
    ) -> None:
        assert self.pool is not None
        expires_at = datetime.now(UTC) + timedelta(seconds=ttl_seconds)
        async with self.pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO idempotency_keys
                  (fingerprint, key, method, path, body_sha256, state, expires_at)
                VALUES ($1, $2, $3, $4, $5, $6, $7)
                ON CONFLICT (fingerprint) DO UPDATE SET
                  updated_at = now()
                """,
                fingerprint,
                key,
                method,
                path,
                body_sha256,
                IdempotencyState.PROCESSING.value,
                expires_at,
            )
        await self.log_event(
            key=key,
            fingerprint=fingerprint,
            event_type="key_created",
            state=IdempotencyState.PROCESSING,
        )

    async def store_response(
        self,
        fingerprint: str,
        state: IdempotencyState,
        response: ResponseEnvelope,
        ttl_seconds: int,
    ) -> None:
        assert self.pool is not None
        expires_at = datetime.now(UTC) + timedelta(seconds=ttl_seconds)
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                UPDATE idempotency_keys
                SET state = $2,
                    status_code = $3,
                    response_headers = $4::jsonb,
                    response_body = $5,
                    updated_at = now(),
                    expires_at = $6
                WHERE fingerprint = $1
                RETURNING key
                """,
                fingerprint,
                state.value,
                response.status_code,
                json.dumps(response.headers),
                response.body,
                expires_at,
            )
        if row:
            await self.log_event(
                key=row["key"],
                fingerprint=fingerprint,
                event_type="response_stored",
                state=state,
                metadata={"status_code": response.status_code},
            )

    async def delete_key(self, key: str) -> int:
        assert self.pool is not None
        async with self.pool.acquire() as conn:
            rows = await conn.fetch("SELECT fingerprint FROM idempotency_keys WHERE key = $1", key)
            result = await conn.execute("DELETE FROM idempotency_keys WHERE key = $1", key)
        count = int(result.rsplit(" ", 1)[-1])
        for row in rows:
            await self.log_event(
                key=key,
                fingerprint=row["fingerprint"],
                event_type="key_expired",
                metadata={"manual": True},
            )
        return count

    async def list_keys(
        self,
        *,
        state: IdempotencyState | None = None,
        path: str | None = None,
        created_after: str | None = None,
        created_before: str | None = None,
        limit: int = 100,
    ) -> list[IdempotencyRecord]:
        assert self.pool is not None
        clauses = ["expires_at > now()"]
        args: list[Any] = []
        if state:
            args.append(state.value)
            clauses.append(f"state = ${len(args)}")
        if path:
            args.append(path)
            clauses.append(f"path = ${len(args)}")
        if created_after:
            args.append(created_after)
            clauses.append(f"created_at >= ${len(args)}")
        if created_before:
            args.append(created_before)
            clauses.append(f"created_at <= ${len(args)}")
        args.append(limit)
        sql = (
            "SELECT * FROM idempotency_keys WHERE "
            + " AND ".join(clauses)
            + f" ORDER BY created_at DESC LIMIT ${len(args)}"
        )
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(sql, *args)
        return [self._row_to_record(row) for row in rows]

    async def get_by_key(self, key: str) -> list[IdempotencyRecord]:
        assert self.pool is not None
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT * FROM idempotency_keys WHERE key = $1 ORDER BY created_at DESC",
                key,
            )
        return [self._row_to_record(row) for row in rows]

    async def log_event(
        self,
        *,
        key: str,
        fingerprint: str,
        event_type: str,
        state: IdempotencyState | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        assert self.pool is not None
        async with self.pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO idempotency_events (key, fingerprint, event_type, state, metadata)
                VALUES ($1, $2, $3, $4, $5::jsonb)
                """,
                key,
                fingerprint,
                event_type,
                state.value if state else None,
                json.dumps(metadata or {}),
            )

    async def audit_events(self, key: str) -> list[AuditEvent]:
        assert self.pool is not None
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT * FROM idempotency_events
                WHERE key = $1
                ORDER BY created_at ASC, id ASC
                """,
                key,
            )
        return [
            AuditEvent(
                key=row["key"],
                fingerprint=row["fingerprint"],
                event_type=row["event_type"],
                state=IdempotencyState(row["state"]) if row["state"] else None,
                metadata=self._jsonb_to_dict(row["metadata"]),
                created_at=row["created_at"],
            )
            for row in rows
        ]

    async def acquire_lock(self, fingerprint: str, timeout_seconds: float) -> str | None:
        assert self.pool is not None
        token = str(uuid.uuid4())
        lock_id = self._advisory_lock_id(fingerprint)
        deadline = time.monotonic() + timeout_seconds
        while time.monotonic() < deadline:
            conn = await self.pool.acquire()
            acquired = await conn.fetchval("SELECT pg_try_advisory_lock($1)", lock_id)
            if acquired:
                self._lock_connections[token] = conn
                return token
            await self.pool.release(conn)
            await asyncio.sleep(self.poll_interval_seconds)
        return None

    async def release_lock(self, fingerprint: str, token: str) -> None:
        assert self.pool is not None
        lock_id = self._advisory_lock_id(fingerprint)
        conn = self._lock_connections.pop(token, None)
        if conn is None:
            return
        try:
            await conn.execute("SELECT pg_advisory_unlock($1)", lock_id)
        finally:
            await self.pool.release(conn)

    def _row_to_record(self, row: asyncpg.Record) -> IdempotencyRecord:
        response = None
        if row["status_code"] is not None:
            response = ResponseEnvelope(
                status_code=row["status_code"],
                headers=self._jsonb_to_dict(row["response_headers"]),
                body=bytes(row["response_body"] or b""),
            )
        return IdempotencyRecord(
            key=row["key"],
            fingerprint=row["fingerprint"],
            method=row["method"],
            path=row["path"],
            body_sha256=row["body_sha256"],
            state=IdempotencyState(row["state"]),
            created_at=row["created_at"],
            updated_at=row["updated_at"],
            expires_at=row["expires_at"],
            response=response,
        )

    @staticmethod
    def _advisory_lock_id(fingerprint: str) -> int:
        digest = hashlib.sha256(fingerprint.encode("utf-8")).digest()[:8]
        return int.from_bytes(digest, "big", signed=True)

    @staticmethod
    def _jsonb_to_dict(value: Any) -> dict[str, Any]:
        if value is None:
            return {}
        if isinstance(value, str):
            return json.loads(value)
        return dict(value)


def encode_record(record: IdempotencyRecord) -> str:
    payload = record.model_dump(mode="json")
    if record.response:
        payload["response"]["body"] = base64.b64encode(record.response.body).decode("ascii")
    return json.dumps(payload)


def decode_record(payload: str) -> IdempotencyRecord:
    data = json.loads(payload)
    if data.get("response"):
        data["response"]["body"] = base64.b64decode(data["response"]["body"])
    return IdempotencyRecord.model_validate(data)
