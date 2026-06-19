from __future__ import annotations

from collections.abc import Awaitable, Callable

from starlette.types import ASGIApp, Message, Receive, Scope, Send

from vaulkey.config import get_settings
from vaulkey.core import IdempotencyProcessor
from vaulkey.models import ResponseEnvelope
from vaulkey.store.base import IdempotencyStore
from vaulkey.store.factory import build_store


class IdempotencyMiddleware:
    def __init__(
        self,
        app: ASGIApp,
        store: IdempotencyStore | None = None,
        ttl_seconds: int | None = None,
        lock_timeout_seconds: float | None = None,
    ) -> None:
        self.app = app
        settings = get_settings()
        self.store = store or build_store(settings)
        self._owns_store = store is None
        self.processor = IdempotencyProcessor(
            self.store,
            ttl_seconds=ttl_seconds or settings.idempotency_ttl_seconds,
            lock_timeout_seconds=lock_timeout_seconds or settings.lock_timeout_seconds,
            lock_poll_interval_seconds=settings.lock_poll_interval_seconds,
        )
        self._initialized = False

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "lifespan":
            await self._ensure_initialized()
            try:
                await self.app(scope, receive, send)
            finally:
                if self._owns_store:
                    await self.store.close()
            return
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        await self._ensure_initialized()
        body = await self._read_body(receive)
        headers = {
            key.decode("latin-1").lower(): value.decode("latin-1")
            for key, value in scope.get("headers", [])
        }
        idempotency_key = headers.get("idempotency-key")

        async def execute() -> ResponseEnvelope:
            return await self._call_app(scope, body)

        response, replayed, age_ms = await self.processor.process(
            idempotency_key=idempotency_key,
            method=scope["method"],
            path=scope.get("path", "/"),
            body=body,
            execute=execute,
        )
        await self._send_response(send, response, replayed=replayed, age_ms=age_ms)

    async def _ensure_initialized(self) -> None:
        if not self._initialized:
            await self.store.initialize()
            self._initialized = True

    @staticmethod
    async def _read_body(receive: Receive) -> bytes:
        chunks: list[bytes] = []
        more_body = True
        while more_body:
            message = await receive()
            chunks.append(message.get("body", b""))
            more_body = message.get("more_body", False)
        return b"".join(chunks)

    async def _call_app(self, scope: Scope, body: bytes) -> ResponseEnvelope:
        messages: list[Message] = []
        consumed = False

        async def replay_receive() -> Message:
            nonlocal consumed
            if consumed:
                return {"type": "http.request", "body": b"", "more_body": False}
            consumed = True
            return {"type": "http.request", "body": body, "more_body": False}

        async def capture_send(message: Message) -> None:
            messages.append(message)

        await self.app(scope, replay_receive, capture_send)
        status_code = 500
        headers: dict[str, str] = {}
        chunks: list[bytes] = []
        for message in messages:
            if message["type"] == "http.response.start":
                status_code = message["status"]
                headers = {
                    key.decode("latin-1"): value.decode("latin-1")
                    for key, value in message.get("headers", [])
                    if key.lower()
                    not in {
                        b"x-idempotent-replayed",
                        b"x-idempotent-age",
                        b"content-length",
                    }
                }
            elif message["type"] == "http.response.body":
                chunks.append(message.get("body", b""))
        return ResponseEnvelope(status_code=status_code, headers=headers, body=b"".join(chunks))

    @staticmethod
    async def _send_response(
        send: Send,
        response: ResponseEnvelope,
        *,
        replayed: bool,
        age_ms: int | None,
    ) -> None:
        headers = dict(response.headers)
        if replayed:
            headers["X-Idempotent-Replayed"] = "true"
            headers["X-Idempotent-Age"] = str(age_ms or 0)
        headers["content-length"] = str(len(response.body))
        raw_headers = [
            (key.lower().encode("latin-1"), value.encode("latin-1"))
            for key, value in headers.items()
        ]
        await send(
            {"type": "http.response.start", "status": response.status_code, "headers": raw_headers}
        )
        await send({"type": "http.response.body", "body": response.body, "more_body": False})
