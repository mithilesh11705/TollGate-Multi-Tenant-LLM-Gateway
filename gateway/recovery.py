from __future__ import annotations

import asyncio
import uuid

import asyncpg
import structlog

from gateway.limits.limiter import RedisLimiter

logger = structlog.get_logger(__name__)


async def recover_stale_requests(
    pool: asyncpg.Pool,
    limiter: RedisLimiter,
    stale_seconds: int = 120,
) -> int:
    """Resolve stale pending rows after a replica crash and mark them estimated."""
    rows = await pool.fetch(
        """
        SELECT request_id, tenant_id, reserved_tokens, reserved_cost_microusd
        FROM requests
        WHERE status = 'pending'
          AND created_at < NOW() - ($1 * INTERVAL '1 second')
        ORDER BY created_at ASC
        LIMIT 500
        """,
        stale_seconds,
    )
    recovered_count = 0
    for row in rows:
        req_id: uuid.UUID = row["request_id"]
        tenant_id: uuid.UUID = row["tenant_id"]
        reserved_tokens: int = int(row["reserved_tokens"])
        reserved_cost: int = int(row["reserved_cost_microusd"])

        async with pool.acquire() as conn, conn.transaction():
            locked = await conn.fetchrow(
                """
                SELECT status FROM requests
                WHERE request_id = $1
                FOR UPDATE
                """,
                req_id,
            )
            if locked is None or locked["status"] != "pending":
                continue

            # Check if any attempt already wrote to usage_ledger before crash
            existing = await conn.fetchrow(
                """
                SELECT COALESCE(SUM(prompt_tokens + completion_tokens), 0) AS total_tokens,
                       COALESCE(SUM(cost_microusd), 0) AS total_cost,
                       COUNT(*) AS cnt
                FROM usage_ledger
                WHERE request_id = $1
                """,
                req_id,
            )
            if int(existing["cnt"]) > 0:
                actual_tokens = int(existing["total_tokens"])
                actual_cost = int(existing["total_cost"])
            else:
                # Conservative estimate: charge reserved tokens & cost
                actual_tokens = reserved_tokens
                actual_cost = reserved_cost
                await conn.execute(
                    """
                    INSERT INTO usage_ledger (
                        request_id, tenant_id, attempt, provider, model,
                        prompt_tokens, completion_tokens, cost_microusd,
                        price_version, usage_source
                    )
                    VALUES ($1, $2, 1, 'unknown', 'unknown', $3, 0, $4, 1, 'estimated')
                    ON CONFLICT (request_id, attempt) DO NOTHING
                    """,
                    req_id,
                    tenant_id,
                    reserved_tokens,
                    reserved_cost,
                )

            await conn.execute(
                """
                UPDATE requests
                SET status = 'recovered', updated_at = NOW()
                WHERE request_id = $1
                """,
                req_id,
            )

        await limiter.settle(
            tenant_id=tenant_id,
            request_id=req_id,
            actual_tokens=actual_tokens,
            actual_cost_microusd=actual_cost,
        )
        recovered_count += 1
        logger.info(
            "recovered_stale_request",
            request_id=str(req_id),
            tenant_id=str(tenant_id),
            actual_cost_microusd=actual_cost,
        )

    return recovered_count


async def recovery_loop(
    pool: asyncpg.Pool,
    limiter: RedisLimiter,
    stale_seconds: int,
    interval_seconds: int,
) -> None:
    while True:
        try:
            await recover_stale_requests(pool, limiter, stale_seconds=stale_seconds)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("recovery_loop_error", error=str(exc))
        await asyncio.sleep(interval_seconds)
