from __future__ import annotations

import hashlib
from typing import Any

import httpx


def content_hash(content: bytes | str | None = None, json: Any = None) -> str:
    if json is not None:
        import json as json_module

        payload = json_module.dumps(json, sort_keys=True, separators=(",", ":")).encode("utf-8")
    elif isinstance(content, str):
        payload = content.encode("utf-8")
    else:
        payload = content or b""
    return hashlib.sha256(payload).hexdigest()


def scoped_key(service: str, operation: str, *, content: bytes | str | None = None, json: Any = None) -> str:
    return f"{service}:{operation}:{content_hash(content=content, json=json)}"


class IdempotencyAsyncClient:
    def __init__(
        self,
        *,
        service: str,
        client: httpx.AsyncClient | None = None,
        **client_kwargs: Any,
    ) -> None:
        self.service = service
        self._owned_client = client is None
        self.client = client or httpx.AsyncClient(**client_kwargs)

    async def __aenter__(self) -> "IdempotencyAsyncClient":
        if self._owned_client:
            await self.client.__aenter__()
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        if self._owned_client:
            await self.client.__aexit__(exc_type, exc, tb)

    async def request(
        self,
        method: str,
        url: str,
        *,
        operation: str,
        idempotency_key: str | None = None,
        content: bytes | str | None = None,
        json: Any = None,
        headers: dict[str, str] | None = None,
        **kwargs: Any,
    ) -> httpx.Response:
        key = idempotency_key or scoped_key(
            self.service,
            operation,
            content=content,
            json=json,
        )
        request_headers = dict(headers or {})
        request_headers["Idempotency-Key"] = key
        return await self.client.request(
            method,
            url,
            content=content,
            json=json,
            headers=request_headers,
            **kwargs,
        )

    async def post(self, url: str, *, operation: str, **kwargs: Any) -> httpx.Response:
        return await self.request("POST", url, operation=operation, **kwargs)

    async def put(self, url: str, *, operation: str, **kwargs: Any) -> httpx.Response:
        return await self.request("PUT", url, operation=operation, **kwargs)

    async def patch(self, url: str, *, operation: str, **kwargs: Any) -> httpx.Response:
        return await self.request("PATCH", url, operation=operation, **kwargs)
