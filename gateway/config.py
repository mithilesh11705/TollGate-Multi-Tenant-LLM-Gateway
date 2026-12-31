from __future__ import annotations

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    postgres_dsn: str = "postgresql://tokengate:tokengate@localhost:5432/tokengate"
    redis_url: str = "redis://localhost:6379/0"
    api_key_pepper: str = "dev-pepper-replace-with-32-byte-random-hex"

    provider_a_name: str = "mock-openai"
    provider_a_url: str = "http://localhost:8001"
    provider_a_api_key: str = "mock-key-a"

    provider_b_name: str = "mock-other"
    provider_b_url: str = "http://localhost:8001"
    provider_b_api_key: str = "mock-key-b"

    max_inflight_per_replica: int = 250
    max_inflight_per_provider: int = 200
    backpressure_wait_seconds: float = 0.25

    httpx_connect_timeout: float = 2.0
    httpx_read_timeout: float = 60.0
    httpx_pool_timeout: float = 2.0
    httpx_max_connections: int = 500
    httpx_max_keepalive: int = 100

    auth_cache_ttl_seconds: float = 15.0
    default_max_tokens: int = 1024
    token_safety_margin: int = 32
    stream_queue_size: int = 64
    client_write_timeout_seconds: float = 5.0

    recovery_stale_seconds: int = 120
    recovery_interval_seconds: int = 30
    enable_recovery_loop: bool = True


def get_settings() -> Settings:
    return Settings()
