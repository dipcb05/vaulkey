# Vaulkey

Vaulkey adds safe retry semantics to HTTP APIs with an `Idempotency-Key` header.

## Quick Start

```bash
docker compose up --build
```

The sidecar listens on `http://localhost:8000`. Configure `PROXY_TARGET_BASE_URL` to the upstream service and call:

```bash
curl -X POST http://localhost:8000/proxy \
  -H 'Idempotency-Key: billing:create-payment:abc123' \
  -H 'X-Forward-Method: POST' \
  -H 'X-Forward-Path: /payments' \
  -d '{"amount":4200}'
```

## FastAPI Integration

```python
from fastapi import FastAPI
from vaulkey import IdempotencyMiddleware

app = FastAPI()
app.add_middleware(IdempotencyMiddleware)
```

## WSGI Integration

```python
from vaulkey.middleware.wsgi import WSGIIdempotencyMiddleware

app = WSGIIdempotencyMiddleware(flask_or_django_wsgi_app)
```

## Store Modes

Set `IDEMPOTENCY_STORE=redis|postgres`.

- `redis`: default. Redis is the fast path for locks and cached responses, while PostgreSQL mirrors state and audit records.
- `postgres`: PostgreSQL is the primary record store and uses advisory locks for duplicate suppression.

Default response TTL is 24 hours:

```bash
IDEMPOTENCY_TTL_SECONDS=86400
```

## Key States

- `PROCESSING`: the first request holds the lock and upstream work is in flight.
- `COMPLETED`: upstream returned a non-5xx response and the full response is replayable.
- `FAILED`: upstream returned a 5xx response and the failure is replayable so retries do not execute again.

Cached replay responses include:

- `X-Idempotent-Replayed: true`
- `X-Idempotent-Age: {ms}`

## Concurrent Duplicate Request Problem

Two identical requests can arrive close together when a client times out, retries aggressively, or a queue delivers duplicate jobs. Without a lock, both requests can charge a card, create an order, or send the same notification.

```mermaid
sequenceDiagram
  participant C1 as Client A
  participant C2 as Client B
  participant M as Vaulkey Middleware
  participant R as Redis Lock/Cache
  participant U as Upstream API
  participant P as PostgreSQL Audit

  C1->>M: POST /payments + Idempotency-Key at t=0ms
  M->>R: cache lookup by fingerprint
  R-->>M: miss
  M->>R: acquire lock
  R-->>M: lock acquired
  M->>P: state PROCESSING, event key_created
  M->>U: execute upstream request

  C2->>M: same POST + same key at t=50ms
  M->>R: cache lookup by fingerprint
  R-->>M: PROCESSING/no response
  M->>R: wait for lock

  U-->>M: 201 Created
  M->>R: store full response, state COMPLETED
  M->>P: event response_stored
  M->>R: release lock
  M-->>C1: 201 Created

  R-->>M: Client B lock wait ends
  M->>R: cache lookup by fingerprint
  R-->>M: cached 201 response
  M->>P: event replay_served
  M-->>C2: same 201 + X-Idempotent-Replayed: true
```

Only the first request touches the upstream application. The duplicate waits and receives the same cached response.

## Admin API

- `GET /admin/keys/{key}` returns state, fingerprint, timestamps, expiry, and cached response body as base64.
- `DELETE /admin/keys/{key}` invalidates all fingerprints for a key.
- `GET /admin/keys?state=COMPLETED&path=/payments&created_after=...` lists keys with filters.
- `GET /admin/audit?key={key}` returns state transition events.

## Python SDK

```python
from sdk.client import IdempotencyAsyncClient

async with IdempotencyAsyncClient(service="billing") as client:
    response = await client.post(
        "https://api.example.com/payments",
        operation="create-payment",
        json={"amount": 4200},
    )
```

The SDK generates keys as:

```text
{service}:{operation}:{content_hash}
```

Developers can pass `idempotency_key=` to override the generated key.
