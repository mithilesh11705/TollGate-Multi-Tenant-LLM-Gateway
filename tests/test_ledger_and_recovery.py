from __future__ import annotations

import uuid

import asyncpg
import redis.asyncio as aioredis

from gateway.accounting import AttemptUsage, insert_pending_request, settle_request
from gateway.auth import TenantContext, create_tenant
from gateway.limits.limiter import RedisLimiter
from gateway.recovery import recover_stale_requests


async def test_idempotent_settlement(
    pg_pool: asyncpg.Pool, redis_client: aioredis.Redis
) -> None:
    tid = await create_tenant(pg_pool, "settle-tenant", 100, 10000, 100_000)
    tenant = TenantContext(tid, "settle-tenant", 100, 10000, 100_000)
    lim = RedisLimiter(redis_client)
    req_id = uuid.uuid4()

    await lim.admit(tenant, req_id, reserved_tokens=100, reserved_cost_microusd=1000)
    await insert_pending_request(
        pg_pool, req_id, tid, reserved_tokens=100, reserved_cost_microusd=1000
    )

    attempts = [
        AttemptUsage(
            attempt=1,
            provider="mock-openai",
            model="gpt-4o-mini",
            prompt_tokens=10,
            completion_tokens=20,
            cost_microusd=250,
            price_version=1,
            usage_source="provider",
        )
    ]
    await settle_request(pg_pool, lim, req_id, tid, "completed", attempts)
    # Duplicate settlement must change nothing
    await settle_request(pg_pool, lim, req_id, tid, "completed", attempts)

    count = await pg_pool.fetchval(
        "SELECT COUNT(*) FROM usage_ledger WHERE request_id = $1", req_id
    )
    assert count == 1
    spent = int(await redis_client.get(lim.budget_key(tid)) or 0)
    assert spent == 250


async def test_crash_recovery_resolves_stale_pending(
    pg_pool: asyncpg.Pool, redis_client: aioredis.Redis
) -> None:
    tid = await create_tenant(pg_pool, "crash-tenant", 100, 10000, 100_000)
    tenant = TenantContext(tid, "crash-tenant", 100, 10000, 100_000)
    lim = RedisLimiter(redis_client)
    req_id = uuid.uuid4()

    await lim.admit(tenant, req_id, reserved_tokens=200, reserved_cost_microusd=1500)
    await pg_pool.execute(
        """
        INSERT INTO requests (
            request_id, tenant_id, status, reserved_tokens, reserved_cost_microusd, created_at
        )
        VALUES ($1, $2, 'pending', 200, 1500, NOW() - INTERVAL '10 minutes')
        """,
        req_id,
        tid,
    )

    recovered = await recover_stale_requests(pg_pool, lim, stale_seconds=60)
    assert recovered == 1

    req_status = await pg_pool.fetchval(
        "SELECT status FROM requests WHERE request_id = $1", req_id
    )
    assert req_status == "recovered"

    ledger_row = await pg_pool.fetchrow(
        "SELECT usage_source, cost_microusd FROM usage_ledger WHERE request_id = $1", req_id
    )
    assert ledger_row is not None
    assert ledger_row["usage_source"] == "estimated"
    assert int(ledger_row["cost_microusd"]) == 1500
