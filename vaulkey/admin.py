from __future__ import annotations

import base64
from datetime import datetime
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query

from vaulkey.models import IdempotencyRecord, IdempotencyState
from vaulkey.store.base import IdempotencyStore


def record_to_admin(record: IdempotencyRecord) -> dict[str, Any]:
    response = None
    if record.response:
        response = {
            "status_code": record.response.status_code,
            "headers": record.response.headers,
            "body_base64": base64.b64encode(record.response.body).decode("ascii"),
        }
    return {
        "key": record.key,
        "fingerprint": record.fingerprint,
        "method": record.method,
        "path": record.path,
        "body_sha256": record.body_sha256,
        "state": record.state,
        "created_at": record.created_at,
        "updated_at": record.updated_at,
        "expires_at": record.expires_at,
        "response": response,
    }


def build_admin_router(get_store: callable) -> APIRouter:
    router = APIRouter(prefix="/admin", tags=["admin"])

    @router.get("/keys/{key}")
    async def get_key(key: str, store: IdempotencyStore = Depends(get_store)) -> dict[str, Any]:
        records = await store.get_by_key(key)
        if not records:
            raise HTTPException(status_code=404, detail="idempotency key not found")
        return {"records": [record_to_admin(record) for record in records]}

    @router.delete("/keys/{key}")
    async def delete_key(key: str, store: IdempotencyStore = Depends(get_store)) -> dict[str, int]:
        deleted = await store.delete_key(key)
        return {"deleted": deleted}

    @router.get("/keys")
    async def list_keys(
        state: IdempotencyState | None = None,
        path: str | None = None,
        created_after: datetime | None = None,
        created_before: datetime | None = None,
        limit: int = Query(default=100, ge=1, le=1000),
        store: IdempotencyStore = Depends(get_store),
    ) -> dict[str, Any]:
        records = await store.list_keys(
            state=state,
            path=path,
            created_after=created_after.isoformat() if created_after else None,
            created_before=created_before.isoformat() if created_before else None,
            limit=limit,
        )
        return {"records": [record_to_admin(record) for record in records]}

    @router.get("/audit")
    async def audit(key: str, store: IdempotencyStore = Depends(get_store)) -> dict[str, Any]:
        events = await store.audit_events(key)
        return {"events": [event.model_dump(mode="json") for event in events]}

    return router
