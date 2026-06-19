from __future__ import annotations

from contextlib import asynccontextmanager
from typing import Any

import httpx
from fastapi import FastAPI, Header, HTTPException, Request, Response

from vaulkey.admin import build_admin_router
from vaulkey.config import get_settings
from vaulkey.core import IdempotencyProcessor
from vaulkey.models import ResponseEnvelope
from vaulkey.store.base import IdempotencyStore
from vaulkey.store.factory import build_store


def create_app(store: IdempotencyStore | None = None) -> FastAPI:
    settings = get_settings()
    active_store = store or build_store(settings)
    processor = IdempotencyProcessor(
        active_store,
        ttl_seconds=settings.idempotency_ttl_seconds,
        lock_timeout_seconds=settings.lock_timeout_seconds,
        lock_poll_interval_seconds=settings.lock_poll_interval_seconds,
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        del app
        await active_store.initialize()
        yield
        await active_store.close()

    app = FastAPI(
        title="Vaulkey Idempotency Sidecar",
        version="0.1.0",
        lifespan=lifespan,
    )

    def get_store() -> IdempotencyStore:
        return active_store

    if settings.admin_enabled:
        app.include_router(build_admin_router(get_store))

    @app.post("/proxy")
    async def proxy(
        request: Request,
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ) -> Response:
        if settings.proxy_target_base_url is None:
            raise HTTPException(status_code=500, detail="PROXY_TARGET_BASE_URL is not configured")

        body = await request.body()
        method = request.headers.get("X-Forward-Method", "POST").upper()
        target_path = request.headers.get("X-Forward-Path", "/")
        target_url = str(settings.proxy_target_base_url).rstrip("/") + target_path

        async def execute() -> ResponseEnvelope:
            forwarded_headers = {
                key: value
                for key, value in request.headers.items()
                if key.lower()
                not in {
                    "host",
                    "content-length",
                    "x-forward-method",
                    "x-forward-path",
                }
            }
            async with httpx.AsyncClient(timeout=30.0) as client:
                upstream = await client.request(
                    method,
                    target_url,
                    content=body,
                    headers=forwarded_headers,
                    params=request.query_params,
                )
            return ResponseEnvelope(
                status_code=upstream.status_code,
                headers={
                    key: value
                    for key, value in upstream.headers.items()
                    if key.lower() not in {"content-length", "transfer-encoding"}
                },
                body=upstream.content,
            )

        envelope, replayed, age_ms = await processor.process(
            idempotency_key=idempotency_key,
            method=method,
            path=target_path,
            body=body,
            execute=execute,
        )
        headers: dict[str, Any] = dict(envelope.headers)
        if replayed:
            headers["X-Idempotent-Replayed"] = "true"
            headers["X-Idempotent-Age"] = str(age_ms or 0)
        return Response(content=envelope.body, status_code=envelope.status_code, headers=headers)

    return app


app = create_app()
