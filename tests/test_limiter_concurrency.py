from __future__ import annotations

import asyncio
import uuid

import asyncpg
import pytest
import redis.asyncio as aioredis

from gateway.auth import TenantContext, create_tenant
from gateway.errors import BudgetExhaustedError, RateLimitError, ServiceUnavailableError
from gateway.limits.limiter import RedisLimiter


async def _run_concurrent_admissions(
    limiters: list[RedisLimiter],
    tenant: TenantContext,
    total_calls: int,
    reserved_tokens: int,
    reserved_cost: int,
) -> tuple[int, int, int]:
    admitted = 0
    rate_limited = 0
    budget_exhausted = 0

    async def one_call(idx: int) -> None:
        nonlocal admitted, rate_limited, budget_exhausted
        lim = limiters[idx % len(limiters)]
        try:
            await lim.admit(
                tenant=tenant,
                request_id=uuid.uuid4(),
                reserved_tokens=reserved_tokens,
                reserved_cost_microusd=reserved_cost,
            )
            admitted += 1
        except RateLimitError as exc:
            assert "Retry-After" in exc.headers
            rate_limited += 1
        except BudgetExhaustedError:
            budget_exhausted += 1

    await asyncio.gather(*(one_call(i) for i in range(total_calls)))
    return admitted, rate_limited, budget_exhausted


async def test_rpm_concurrency_across_3_replicas(redis_client: aioredis.Redis) -> None:
    limiters = [RedisLimiter(redis_client) for _ in range(3)]
    tenant = TenantContext(
        tenant_id=uuid.uuid4(),
        tenant_name="rpm-test",
        rpm_limit=100,
        tpm_limit=10_000_000,
        budget_microusd=100_000_000,
    )
    admitted, rate_limited, _ = await _run_concurrent_admissions(
        limiters, tenant, total_calls=1000, reserved_tokens=10, reserved_cost=10
    )
    assert admitted == 100
    assert rate_limited == 900


async def test_tpm_concurrency_across_3_replicas(redis_client: aioredis.Redis) -> None:
    limiters = [RedisLimiter(redis_client) for _ in range(3)]
    tenant = TenantContext(
        tenant_id=uuid.uuid4(),
        tenant_name="tpm-test",
        rpm_limit=10_000,
        tpm_limit=1000,
        budget_microusd=100_000_000,
    )
    admitted, rate_limited, _ = await _run_concurrent_admissions(
        limiters, tenant, total_calls=200, reserved_tokens=100, reserved_cost=10
    )
    assert admitted == 10
    assert rate_limited == 190


async def test_budget_concurrency_across_3_replicas(redis_client: aioredis.Redis) -> None:
    limiters = [RedisLimiter(redis_client) for _ in range(3)]
    tenant = TenantContext(
        tenant_id=uuid.uuid4(),
        tenant_name="budget-test",
        rpm_limit=10_000,
        tpm_limit=10_000_000,
        budget_microusd=5000,
    )
    admitted, _, budget_exhausted = await _run_concurrent_admissions(
        limiters, tenant, total_calls=200, reserved_tokens=10, reserved_cost=500
    )
    assert admitted == 10
    assert budget_exhausted == 190


async def test_redis_fail_closed_and_rebuild(
    pg_pool: asyncpg.Pool, redis_client: aioredis.Redis
) -> None:
    tid = await create_tenant(pg_pool, "rebuild-tenant", 100, 10000, 50000)
    req_id = uuid.uuid4()
    await pg_pool.execute(
        """
        INSERT INTO requests (
            request_id, tenant_id, status, reserved_tokens, reserved_cost_microusd
        )
        VALUES ($1, $2, 'completed', 100, 500)
        """,
        req_id,
        tid,
    )
    await pg_pool.execute(
        """
        INSERT INTO usage_ledger (
            request_id, tenant_id, attempt, provider, model,
            prompt_tokens, completion_tokens, cost_microusd, price_version, usage_source
        )
        VALUES ($1, $2, 1, 'mock-openai', 'gpt-4o-mini', 10, 20, 1234, 1, 'provider')
        """,
        req_id,
        tid,
    )

    lim = RedisLimiter(redis_client)
    rebuilt = await lim.rebuild_budgets_from_postgres(pg_pool)
    assert rebuilt == 1
    spent = int(await redis_client.get(lim.budget_key(tid)) or 0)
    assert spent == 1234

    # Fail closed on unreachable Redis
    bad_redis = aioredis.from_url("redis://127.0.0.1:6399/0", socket_connect_timeout=0.2)
    bad_lim = RedisLimiter(bad_redis)
    tenant = TenantContext(tid, "rebuild-tenant", 100, 10000, 50000)
    with pytest.raises(ServiceUnavailableError):
        await bad_lim.admit(tenant, uuid.uuid4(), 10, 10)
    await bad_redis.aclose()
