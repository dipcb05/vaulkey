from vaulkey.config import Settings
from vaulkey.store.base import IdempotencyStore
from vaulkey.store.postgres import PostgreSQLStore
from vaulkey.store.redis import RedisStore


def build_store(settings: Settings) -> IdempotencyStore:
    if settings.idempotency_store == "postgres":
        return PostgreSQLStore(
            settings.database_url,
            poll_interval_seconds=settings.lock_poll_interval_seconds,
        )
    if settings.idempotency_store == "redis":
        return RedisStore(
            settings.redis_url,
            settings.database_url,
            poll_interval_seconds=settings.lock_poll_interval_seconds,
        )
    raise ValueError("IDEMPOTENCY_STORE must be 'redis' or 'postgres'")
