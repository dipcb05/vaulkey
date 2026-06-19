from __future__ import annotations

from collections.abc import Callable, Iterable
from typing import Any

import anyio

from vaulkey.config import get_settings
from vaulkey.core import IdempotencyProcessor
from vaulkey.models import ResponseEnvelope
from vaulkey.store.base import IdempotencyStore
from vaulkey.store.factory import build_store


class WSGIIdempotencyMiddleware:
    def __init__(
        self,
        app: Callable[..., Iterable[bytes]],
        store: IdempotencyStore | None = None,
        ttl_seconds: int | None = None,
    ) -> None:
        self.app = app
        settings = get_settings()
        self.store = store or build_store(settings)
        anyio.run(self.store.initialize)
        self.processor = IdempotencyProcessor(
            self.store,
            ttl_seconds=ttl_seconds or settings.idempotency_ttl_seconds,
            lock_timeout_seconds=settings.lock_timeout_seconds,
            lock_poll_interval_seconds=settings.lock_poll_interval_seconds,
        )

    def __call__(self, environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterable[bytes]:
        body = environ["wsgi.input"].read(int(environ.get("CONTENT_LENGTH") or 0))
        idempotency_key = environ.get("HTTP_IDEMPOTENCY_KEY")
        method = environ.get("REQUEST_METHOD", "GET")
        path = environ.get("PATH_INFO", "/")

        async def run() -> tuple[ResponseEnvelope, bool, int | None]:
            async def execute() -> ResponseEnvelope:
                return self._call_app(environ, body)

            return await self.processor.process(
                idempotency_key=idempotency_key,
                method=method,
                path=path,
                body=body,
                execute=execute,
            )

        response, replayed, age_ms = anyio.run(run)
        headers = list(response.headers.items())
        if replayed:
            headers.append(("X-Idempotent-Replayed", "true"))
            headers.append(("X-Idempotent-Age", str(age_ms or 0)))
        headers.append(("Content-Length", str(len(response.body))))
        start_response(f"{response.status_code} {self._reason(response.status_code)}", headers)
        return [response.body]

    def _call_app(self, environ: dict[str, Any], body: bytes) -> ResponseEnvelope:
        from io import BytesIO

        captured: dict[str, Any] = {}
        environ = dict(environ)
        environ["wsgi.input"] = BytesIO(body)
        environ["CONTENT_LENGTH"] = str(len(body))

        def capture_start_response(status: str, headers: list[tuple[str, str]], exc_info=None):
            captured["status"] = status
            captured["headers"] = headers
            return None

        chunks = list(self.app(environ, capture_start_response))
        status_code = int(captured["status"].split(" ", 1)[0])
        headers = {
            key: value
            for key, value in captured.get("headers", [])
            if key.lower() not in {"content-length", "x-idempotent-replayed", "x-idempotent-age"}
        }
        return ResponseEnvelope(status_code=status_code, headers=headers, body=b"".join(chunks))

    @staticmethod
    def _reason(status_code: int) -> str:
        return {
            200: "OK",
            201: "Created",
            202: "Accepted",
            400: "Bad Request",
            404: "Not Found",
            409: "Conflict",
            500: "Internal Server Error",
        }.get(status_code, "OK")
