from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Any

from vaulkey.fingerprint import compute_fingerprint
from vaulkey.models import IdempotencyState, ResponseEnvelope
from vaulkey.store.base import IdempotencyStore


class IdempotencyProcessor:
    def __init__(
        self,
        store: IdempotencyStore,
        *,
        ttl_seconds: int = 86_400,
        lock_timeout_seconds: float = 30.0,
        lock_poll_interval_seconds: float = 0.05,
    ) -> None:
        self.store = store
        self.ttl_seconds = ttl_seconds
        self.lock_timeout_seconds = lock_timeout_seconds
        self.lock_poll_interval_seconds = lock_poll_interval_seconds

    async def process(
        self,
        *,
        idempotency_key: str | None,
        method: str,
        path: str,
        body: bytes,
        execute: Callable[[], Awaitable[ResponseEnvelope]],
    ) -> tuple[ResponseEnvelope, bool, int | None]:
        if not idempotency_key:
            return await execute(), False, None

        fingerprint, body_sha256 = compute_fingerprint(idempotency_key, method, path, body)
        record = await self.store.get_record(fingerprint)
        replay = await self._replay_if_available(record)
        if replay:
            response, age_ms = replay
            await self.store.log_event(
                key=idempotency_key,
                fingerprint=fingerprint,
                event_type="replay_served",
                state=record.state if record else None,
                metadata={"age_ms": age_ms},
            )
            return response, True, age_ms

        token = await self.store.acquire_lock(fingerprint, self.lock_timeout_seconds)
        if token is None:
            record = await self._wait_for_response(fingerprint)
            replay = await self._replay_if_available(record)
            if replay:
                response, age_ms = replay
                await self.store.log_event(
                    key=idempotency_key,
                    fingerprint=fingerprint,
                    event_type="replay_served",
                    state=record.state if record else None,
                    metadata={"age_ms": age_ms, "after_lock_timeout": True},
                )
                return response, True, age_ms
            return ResponseEnvelope(
                status_code=409,
                headers={"content-type": "application/json"},
                body=b'{"detail":"idempotency lock timeout"}',
            ), False, None

        try:
            record = await self.store.get_record(fingerprint)
            replay = await self._replay_if_available(record)
            if replay:
                response, age_ms = replay
                await self.store.log_event(
                    key=idempotency_key,
                    fingerprint=fingerprint,
                    event_type="replay_served",
                    state=record.state if record else None,
                    metadata={"age_ms": age_ms, "after_lock_wait": True},
                )
                return response, True, age_ms

            await self.store.create_processing(
                key=idempotency_key,
                fingerprint=fingerprint,
                method=method,
                path=path,
                body_sha256=body_sha256,
                ttl_seconds=self.ttl_seconds,
            )
            await self.store.log_event(
                key=idempotency_key,
                fingerprint=fingerprint,
                event_type="lock_acquired",
                state=IdempotencyState.PROCESSING,
            )

            response = await execute()
            state = (
                IdempotencyState.FAILED
                if 500 <= response.status_code <= 599
                else IdempotencyState.COMPLETED
            )
            await self.store.store_response(fingerprint, state, response, self.ttl_seconds)
            return response, False, None
        finally:
            await self.store.release_lock(fingerprint, token)

    async def _wait_for_response(self, fingerprint: str) -> Any:
        deadline = asyncio.get_running_loop().time() + self.lock_timeout_seconds
        while asyncio.get_running_loop().time() < deadline:
            record = await self.store.get_record(fingerprint)
            replay = await self._replay_if_available(record)
            if replay:
                return record
            await asyncio.sleep(self.lock_poll_interval_seconds)
        return None

    @staticmethod
    async def _replay_if_available(record: Any) -> tuple[ResponseEnvelope, int] | None:
        if not record or record.state not in {IdempotencyState.COMPLETED, IdempotencyState.FAILED}:
            return None
        if record.response is None:
            return None
        age_ms = int((datetime.now(UTC) - record.created_at).total_seconds() * 1000)
        return record.response, max(0, age_ms)
