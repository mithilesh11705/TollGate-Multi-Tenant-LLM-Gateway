from __future__ import annotations

import asyncio
import json

import asyncpg
import httpx
import redis.asyncio as aioredis

from gateway.auth import create_tenant, issue_api_key
from gateway.providers.breaker import BreakerState, CircuitBreaker
from tests.conftest import PEPPER, POSTGRES_DSN, REDIS_URL


async def test_streaming_split_utf8_and_tool_calls(
    pg_pool: asyncpg.Pool, gateway_client: httpx.AsyncClient
) -> None:
    tid = await create_tenant(pg_pool, "stream-tenant", 100, 100_000, 1_000_000)
    _, _, api_key = await issue_api_key(pg_pool, PEPPER, tid)

    # Split multi-byte UTF-8 chunks + include_usage=False (gateway must strip usage chunk)
    async with gateway_client.stream(
        "POST",
        "/v1/chat/completions",
        headers={
            "Authorization": f"Bearer {api_key}",
            "X-Mock-Split-Chunks": "1",
        },
        json={
            "model": "gpt-4o-mini",
            "messages": [{"role": "user", "content": "hi"}],
            "stream": True,
        },
    ) as resp:
        assert resp.status_code == 200
        body = (await resp.aread()).decode("utf-8")

    assert "🚀" in body
    assert "data: [DONE]" in body
    assert '"usage"' not in body

    # Tool calls + include_usage=True
    async with gateway_client.stream(
        "POST",
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {api_key}"},
        json={
            "model": "gpt-4o-mini",
            "messages": [{"role": "user", "content": "weather?"}],
            "stream": True,
            "stream_options": {"include_usage": True},
            "tools": [
                {
                    "type": "function",
                    "function": {"name": "get_weather", "parameters": {"type": "object"}},
                }
            ],
        },
    ) as resp2:
        assert resp2.status_code == 200
        body2 = (await resp2.aread()).decode("utf-8")

    assert "tool_calls" in body2
    assert "get_weather" in body2
    assert '"usage"' in body2


async def test_mid_stream_drop_and_breaker(
    pg_pool: asyncpg.Pool, redis_client: aioredis.Redis
) -> None:
    import uuid
    from unittest.mock import MagicMock

    from gateway.accounting import PriceBook
    from gateway.limits.limiter import RedisLimiter
    from gateway.providers.base import NormalizedChunk, ProviderCallError
    from gateway.providers.router import ActiveStream
    from gateway.streaming import stream_response_generator

    tid = await create_tenant(pg_pool, "drop-tenant", 100, 100_000, 1_000_000)
    req_id = uuid.uuid4()
    await pg_pool.execute(
        """
        INSERT INTO requests (
            request_id, tenant_id, status, reserved_tokens, reserved_cost_microusd
        )
        VALUES ($1, $2, 'pending', 100, 1000)
        """,
        req_id,
        tid,
    )

    async def failing_rest():
        yield NormalizedChunk(
            raw_sse_bytes=b'data: {"choices":[{"delta":{"content":"hi"}}]}\n\n',
            is_content=True,
            text_delta="hi",
        )
        raise ProviderCallError("Simulated mid-stream drop", status_code=502, retryable=True)

    active = ActiveStream(
        provider_name="mock-openai",
        attempt=1,
        first_chunk=NormalizedChunk(
            raw_sse_bytes=b'data: {"choices":[{"delta":{"role":"assistant"}}]}\n\n',
            is_content=False,
        ),
        rest_iter=failing_rest(),
        upstream_wait_seconds=0.01,
        semaphore=asyncio.Semaphore(10),
    )
    await active.semaphore.acquire()

    lim = RedisLimiter(redis_client)
    pb = PriceBook(pg_pool)
    await pb.refresh()

    chunks: list[bytes] = []
    async for raw in stream_response_generator(
        active=active,
        prior_attempts=[],
        request_id=req_id,
        tenant_id=tid,
        model="gpt-4o-mini",
        estimated_prompt_tokens=10,
        max_tokens=16,
        client_wants_usage=False,
        pool=pg_pool,
        limiter=lim,
        price_book=pb,
        queue_size=16,
        client_write_timeout=2.0,
        request_start_perf=0.0,
        on_done_callback=MagicMock(),
    ):
        chunks.append(raw)

    body = b"".join(chunks).decode("utf-8")
    assert "upstream_stream_error" in body
    assert "data: [DONE]" in body

    # Circuit breaker state transitions
    breaker = CircuitBreaker("test-prov", failure_threshold=2, recovery_timeout_seconds=0.1)
    assert breaker.allow_request()
    breaker.record_failure()
    assert breaker.state == BreakerState.CLOSED
    breaker.record_failure()
    assert breaker.state == BreakerState.OPEN
    assert not breaker.allow_request()
    await asyncio.sleep(0.15)
    assert breaker.state == BreakerState.HALF_OPEN
    assert breaker.allow_request()
    breaker.record_success()
    assert breaker.state == BreakerState.CLOSED


async def test_client_disconnect_drains_and_settles(
    pg_pool: asyncpg.Pool, gateway_client: httpx.AsyncClient
) -> None:
    tid = await create_tenant(pg_pool, "disconnect-tenant", 100, 100_000, 1_000_000)
    _, _, api_key = await issue_api_key(pg_pool, PEPPER, tid)

    async with gateway_client.stream(
        "POST",
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {api_key}"},
        json={
            "model": "gpt-4o-mini",
            "messages": [{"role": "user", "content": "hello"}],
            "stream": True,
            "max_tokens": 8,
        },
    ) as resp:
        assert resp.status_code == 200
        # Read just one chunk then close early
        async for _ in resp.aiter_bytes():
            break

    await asyncio.sleep(0.3)
    row = await pg_pool.fetchrow(
        "SELECT status FROM requests WHERE tenant_id = $1", tid
    )
    assert row is not None
    assert row["status"] in ("completed", "failed")
    ledger_cnt = await pg_pool.fetchval(
        "SELECT COUNT(*) FROM usage_ledger WHERE tenant_id = $1", tid
    )
    assert ledger_cnt == 1


async def test_provider_b_translation_e2e(
    pg_pool: asyncpg.Pool, gateway_client: httpx.AsyncClient
) -> None:
    """Force Provider A to fail, verifying fallback to Provider B."""
    from gateway.config import Settings
    from gateway.main import create_app
    from mock_provider.app import app as mock_app

    tid = await create_tenant(pg_pool, "provb-tenant", 100, 100_000, 1_000_000)
    _, _, api_key = await issue_api_key(pg_pool, PEPPER, tid)

    settings = Settings(
        postgres_dsn=POSTGRES_DSN,
        redis_url=REDIS_URL,
        api_key_pepper=PEPPER,
        provider_a_url="http://127.0.0.1:59999",
        provider_b_url="http://mock",
        enable_recovery_loop=False,
    )
    gw_app = create_app(settings_override=settings)
    async with gw_app.router.lifespan_context(gw_app):
        gw_state = gw_app.state.gw
        # Keep Provider A pointing to dead port; route Provider B to mock_app
        gw_state.router._adapters[1]._client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=mock_app), base_url="http://mock"
        )
        gw_state.router._adapters[1]._base_url = "http://mock"

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=gw_app), base_url="http://gateway"
        ) as client:
            r = await client.post(
                "/v1/chat/completions",
                headers={"Authorization": f"Bearer {api_key}"},
                json={"model": "claude-3-5-haiku", "messages": [{"role": "user", "content": "hi"}]},
            )
            assert r.status_code == 200
            data = r.json()
            assert "Fallback from Provider B" in data["choices"][0]["message"]["content"]

            # Streaming fallback to Provider B
            async with client.stream(
                "POST",
                "/v1/chat/completions",
                headers={"Authorization": f"Bearer {api_key}"},
                json={
                    "model": "claude-3-5-haiku",
                    "messages": [{"role": "user", "content": "hi"}],
                    "stream": True,
                },
            ) as sr:
                assert sr.status_code == 200
                text = (await sr.aread()).decode("utf-8")
                assert "Fallback" in text
                assert "data: [DONE]" in text

        await gw_state.router._adapters[1]._client.aclose()
    _ = json.dumps({"ok": True})


async def test_backpressure_overload_returns_503(pg_pool: asyncpg.Pool) -> None:
    """When replica capacity is saturated, excess requests fail fast with 503 + Retry-After."""
    from gateway.config import Settings
    from gateway.main import create_app
    from mock_provider.app import app as mock_app

    tid = await create_tenant(pg_pool, "bp-tenant", 1000, 1_000_000, 10_000_000)
    _, _, api_key = await issue_api_key(pg_pool, PEPPER, tid)

    settings = Settings(
        postgres_dsn=POSTGRES_DSN,
        redis_url=REDIS_URL,
        api_key_pepper=PEPPER,
        provider_a_url="http://mock",
        provider_b_url="http://mock",
        max_inflight_per_replica=1,
        backpressure_wait_seconds=0.05,
        enable_recovery_loop=False,
    )
    gw_app = create_app(settings_override=settings)
    async with gw_app.router.lifespan_context(gw_app):
        gw_state = gw_app.state.gw
        await gw_state.http_client.aclose()
        gw_state.http_client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=mock_app), base_url="http://mock"
        )
        for adapter in gw_state.router._adapters:
            adapter._client = gw_state.http_client
            adapter._base_url = "http://mock"

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=gw_app), base_url="http://gateway"
        ) as client:
            r1_task = asyncio.create_task(
                client.post(
                    "/v1/chat/completions",
                    headers={
                        "Authorization": f"Bearer {api_key}",
                        "X-Mock-First-Token-Delay-Ms": "300",
                    },
                    json={
                        "model": "gpt-4o-mini",
                        "messages": [{"role": "user", "content": "slow"}],
                    },
                )
            )
            await asyncio.sleep(0.05)
            r2 = await client.post(
                "/v1/chat/completions",
                headers={"Authorization": f"Bearer {api_key}"},
                json={"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "fast"}]},
            )
            r1 = await r1_task

        assert r1.status_code == 200
        assert r2.status_code == 503
        assert "Retry-After" in r2.headers
        assert r2.json()["error"]["code"] == "service_unavailable"

