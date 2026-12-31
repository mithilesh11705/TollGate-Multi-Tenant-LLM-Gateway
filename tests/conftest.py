from __future__ import annotations

import os
from collections.abc import AsyncIterator

import asyncpg
import httpx
import pytest
import redis.asyncio as aioredis
from alembic import command
from alembic.config import Config

from gateway.config import Settings
from gateway.main import create_app
from mock_provider.app import app as mock_app

POSTGRES_DSN = os.getenv(
    "POSTGRES_DSN", "postgresql://tokengate:tokengate@localhost:5432/tokengate"
)
ALEMBIC_DSN = os.getenv(
    "ALEMBIC_DSN", "postgresql+psycopg://tokengate:tokengate@localhost:5432/tokengate"
)
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
PEPPER = os.getenv("API_KEY_PEPPER", "test-pepper-0123456789abcdef0123456789abcdef")


@pytest.fixture(scope="session", autouse=True)
def apply_migrations() -> None:
    os.environ["ALEMBIC_DSN"] = ALEMBIC_DSN
    cfg = Config("alembic.ini")
    cfg.set_main_option("sqlalchemy.url", ALEMBIC_DSN)
    command.upgrade(cfg, "head")


@pytest.fixture
async def pg_pool() -> AsyncIterator[asyncpg.Pool]:
    pool = await asyncpg.create_pool(POSTGRES_DSN, min_size=2, max_size=20)
    assert pool is not None
    await pool.execute("TRUNCATE usage_ledger, requests, api_keys, tenants CASCADE")
    yield pool
    await pool.close()


@pytest.fixture
async def redis_client() -> AsyncIterator[aioredis.Redis]:
    pool = aioredis.BlockingConnectionPool.from_url(
        REDIS_URL, decode_responses=False, max_connections=64, timeout=15
    )
    client = aioredis.Redis(connection_pool=pool)
    await client.flushdb()
    yield client
    await client.aclose()
    await pool.disconnect()


@pytest.fixture
async def gateway_client(
    pg_pool: asyncpg.Pool, redis_client: aioredis.Redis
) -> AsyncIterator[httpx.AsyncClient]:
    mock_transport = httpx.ASGITransport(app=mock_app)
    settings = Settings(
        postgres_dsn=POSTGRES_DSN,
        redis_url=REDIS_URL,
        api_key_pepper=PEPPER,
        provider_a_url="http://mock",
        provider_b_url="http://mock",
        enable_recovery_loop=False,
        auth_cache_ttl_seconds=0.5,
    )
    gw_app = create_app(settings_override=settings)
    async with gw_app.router.lifespan_context(gw_app):
        # Route gateway's outbound httpx client to in-process mock_app
        gw_state = gw_app.state.gw
        await gw_state.http_client.aclose()
        gw_state.http_client = httpx.AsyncClient(transport=mock_transport, base_url="http://mock")
        for adapter in gw_state.router._adapters:
            adapter._client = gw_state.http_client
            adapter._base_url = "http://mock"

        gw_transport = httpx.ASGITransport(app=gw_app)
        async with httpx.AsyncClient(transport=gw_transport, base_url="http://gateway") as client:
            yield client
