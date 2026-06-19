from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any

from vaulkey.models import AuditEvent, IdempotencyRecord, IdempotencyState, ResponseEnvelope


class IdempotencyStore(ABC):
    @abstractmethod
    async def initialize(self) -> None: ...

    @abstractmethod
    async def close(self) -> None: ...

    @abstractmethod
    async def get_record(self, fingerprint: str) -> IdempotencyRecord | None: ...

    @abstractmethod
    async def create_processing(
        self,
        *,
        key: str,
        fingerprint: str,
        method: str,
        path: str,
        body_sha256: str,
        ttl_seconds: int,
    ) -> None: ...

    @abstractmethod
    async def store_response(
        self,
        fingerprint: str,
        state: IdempotencyState,
        response: ResponseEnvelope,
        ttl_seconds: int,
    ) -> None: ...

    @abstractmethod
    async def delete_key(self, key: str) -> int: ...

    @abstractmethod
    async def list_keys(
        self,
        *,
        state: IdempotencyState | None = None,
        path: str | None = None,
        created_after: str | None = None,
        created_before: str | None = None,
        limit: int = 100,
    ) -> list[IdempotencyRecord]: ...

    @abstractmethod
    async def get_by_key(self, key: str) -> list[IdempotencyRecord]: ...

    @abstractmethod
    async def log_event(
        self,
        *,
        key: str,
        fingerprint: str,
        event_type: str,
        state: IdempotencyState | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> None: ...

    @abstractmethod
    async def audit_events(self, key: str) -> list[AuditEvent]: ...

    @abstractmethod
    async def acquire_lock(self, fingerprint: str, timeout_seconds: float) -> str | None: ...

    @abstractmethod
    async def release_lock(self, fingerprint: str, token: str) -> None: ...
