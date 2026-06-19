from __future__ import annotations

import asyncio
import time
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from redis.asyncio import Redis

from vaulkey.models import AuditEvent, IdempotencyRecord, IdempotencyState, ResponseEnvelope
from vaulkey.store.base import IdempotencyStore
from vaulkey.store.postgres import PostgreSQLStore, decode_record, encode_record


class RedisStore(IdempotencyStore):
    def __init__(
        self,
        redis_url: str,
        database_url: str,
        poll_interval_seconds: float = 0.05,
    ) -> None:
        self.redis_url = redis_url
        self.redis: Redis | None = None
        self.durable = PostgreSQLStore(database_url, poll_interval_seconds)
        self.poll_interval_seconds = poll_interval_seconds

    async def initialize(self) -> None:
        self.redis = Redis.from_url(self.redis_url, decode_responses=True)
        await self.redis.ping()
        await self.durable.initialize()

    async def close(self) -> None:
        if self.redis is not None:
            await self.redis.aclose()
        await self.durable.close()

    async def get_record(self, fingerprint: str) -> IdempotencyRecord | None:
        assert self.redis is not None
        cached = await self.redis.get(self._record_key(fingerprint))
        if cached:
            return decode_record(cached)
        record = await self.durable.get_record(fingerprint)
        if record:
            ttl_ms = max(1, int((record.expires_at - datetime.now(UTC)).total_seconds() * 1000))
            await self.redis.set(self._record_key(fingerprint), encode_record(record), px=ttl_ms)
        return record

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
        await self.durable.create_processing(
            key=key,
            fingerprint=fingerprint,
            method=method,
            path=path,
            body_sha256=body_sha256,
            ttl_seconds=ttl_seconds,
        )
        record = await self.durable.get_record(fingerprint)
        if record:
            await self._cache_record(record, ttl_seconds)

    async def store_response(
        self,
        fingerprint: str,
        state: IdempotencyState,
        response: ResponseEnvelope,
        ttl_seconds: int,
    ) -> None:
        await self.durable.store_response(fingerprint, state, response, ttl_seconds)
        record = await self.durable.get_record(fingerprint)
        if record:
            await self._cache_record(record, ttl_seconds)

    async def delete_key(self, key: str) -> int:
        records = await self.durable.get_by_key(key)
        assert self.redis is not None
        for record in records:
            await self.redis.delete(self._record_key(record.fingerprint))
        return await self.durable.delete_key(key)

    async def list_keys(
        self,
        *,
        state: IdempotencyState | None = None,
        path: str | None = None,
        created_after: str | None = None,
        created_before: str | None = None,
        limit: int = 100,
    ) -> list[IdempotencyRecord]:
        return await self.durable.list_keys(
            state=state,
            path=path,
            created_after=created_after,
            created_before=created_before,
            limit=limit,
        )

    async def get_by_key(self, key: str) -> list[IdempotencyRecord]:
        return await self.durable.get_by_key(key)

    async def log_event(
        self,
        *,
        key: str,
        fingerprint: str,
        event_type: str,
        state: IdempotencyState | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        await self.durable.log_event(
            key=key,
            fingerprint=fingerprint,
            event_type=event_type,
            state=state,
            metadata=metadata,
        )

    async def audit_events(self, key: str) -> list[AuditEvent]:
        return await self.durable.audit_events(key)

    async def acquire_lock(self, fingerprint: str, timeout_seconds: float) -> str | None:
        assert self.redis is not None
        token = str(uuid.uuid4())
        deadline = time.monotonic() + timeout_seconds
        while time.monotonic() < deadline:
            acquired = await self.redis.set(
                self._lock_key(fingerprint),
                token,
                nx=True,
                px=int(timeout_seconds * 1000),
            )
            if acquired:
                return token
            await asyncio.sleep(self.poll_interval_seconds)
        return None

    async def release_lock(self, fingerprint: str, token: str) -> None:
        assert self.redis is not None
        script = """
        if redis.call("get", KEYS[1]) == ARGV[1] then
          return redis.call("del", KEYS[1])
        end
        return 0
        """
        await self.redis.eval(script, 1, self._lock_key(fingerprint), token)

    async def _cache_record(self, record: IdempotencyRecord, ttl_seconds: int) -> None:
        assert self.redis is not None
        ttl = max(1, ttl_seconds)
        await self.redis.set(self._record_key(record.fingerprint), encode_record(record), ex=ttl)

    @staticmethod
    def _record_key(fingerprint: str) -> str:
        return f"idempotency:record:{fingerprint}"

    @staticmethod
    def _lock_key(fingerprint: str) -> str:
        return f"idempotency:lock:{fingerprint}"
