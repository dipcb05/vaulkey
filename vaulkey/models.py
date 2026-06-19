from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, Field


class IdempotencyState(StrEnum):
    PROCESSING = "PROCESSING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


class ResponseEnvelope(BaseModel):
    status_code: int
    headers: dict[str, str] = Field(default_factory=dict)
    body: bytes = b""


class IdempotencyRecord(BaseModel):
    key: str
    fingerprint: str
    method: str
    path: str
    body_sha256: str
    state: IdempotencyState
    created_at: datetime
    updated_at: datetime
    expires_at: datetime
    response: ResponseEnvelope | None = None


class AuditEvent(BaseModel):
    key: str
    fingerprint: str
    event_type: str
    state: IdempotencyState | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime | None = None


class KeyListFilter(BaseModel):
    state: IdempotencyState | None = None
    path: str | None = None
    created_after: datetime | None = None
    created_before: datetime | None = None
