from functools import lru_cache

from pydantic import AnyHttpUrl, Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8")

    redis_url: str = Field(default="redis://redis:6379/0", alias="REDIS_URL")
    database_url: str = Field(
        default="postgresql://vaulkey:vaulkey@postgres:5432/vaulkey",
        alias="DATABASE_URL",
    )
    idempotency_store: str = Field(default="redis", alias="IDEMPOTENCY_STORE")
    idempotency_ttl_seconds: int = Field(default=86_400, alias="IDEMPOTENCY_TTL_SECONDS")
    lock_timeout_seconds: float = Field(default=30.0, alias="IDEMPOTENCY_LOCK_TIMEOUT_SECONDS")
    lock_poll_interval_seconds: float = Field(
        default=0.05,
        alias="IDEMPOTENCY_LOCK_POLL_INTERVAL_SECONDS",
    )
    proxy_target_base_url: AnyHttpUrl | None = Field(default=None, alias="PROXY_TARGET_BASE_URL")
    admin_enabled: bool = Field(default=True, alias="ADMIN_ENABLED")


@lru_cache
def get_settings() -> Settings:
    return Settings()
