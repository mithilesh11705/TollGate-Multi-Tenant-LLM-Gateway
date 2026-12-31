from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Any

import asyncpg
import tiktoken

from gateway.limits.limiter import RedisLimiter
from gateway.metrics import GATEWAY_USAGE_TOTAL

_ENCODING: tiktoken.Encoding | None
try:
    _ENCODING = tiktoken.get_encoding("cl100k_base")
except Exception:
    _ENCODING = None


@dataclass(frozen=True)
class PriceRate:
    provider: str
    model: str
    version: int
    input_microusd_per_1m: int
    output_microusd_per_1m: int

    def compute_cost(self, prompt_tokens: int, completion_tokens: int) -> int:
        input_cost = (prompt_tokens * self.input_microusd_per_1m + 999_999) // 1_000_000
        output_cost = (completion_tokens * self.output_microusd_per_1m + 999_999) // 1_000_000
        return input_cost + output_cost


DEFAULT_PRICE = PriceRate(
    provider="default",
    model="default",
    version=1,
    input_microusd_per_1m=250_000,
    output_microusd_per_1m=1_250_000,
)


def estimate_prompt_tokens(messages: list[dict[str, Any]]) -> int:
    total = 3
    for msg in messages:
        total += 4
        content = msg.get("content")
        if isinstance(content, str):
            if _ENCODING is not None:
                total += len(_ENCODING.encode(content))
            else:
                total += max(1, len(content) // 4)
        elif isinstance(content, list):
            for part in content:
                text = str(part.get("text", "")) if isinstance(part, dict) else str(part)
                if _ENCODING is not None:
                    total += len(_ENCODING.encode(text))
                else:
                    total += max(1, len(text) // 4)
    return max(4, total)


def estimate_text_tokens(text: str) -> int:
    if not text:
        return 0
    if _ENCODING is not None:
        return len(_ENCODING.encode(text))
    return max(1, len(text) // 4)


class PriceBook:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool
        self._cache: dict[tuple[str, str], PriceRate] = {}

    async def refresh(self) -> None:
        rows = await self._pool.fetch(
            """
            SELECT DISTINCT ON (provider, model)
                provider, model, version, input_microusd_per_1m, output_microusd_per_1m
            FROM prices
            ORDER BY provider, model, version DESC
            """
        )
        new_cache: dict[tuple[str, str], PriceRate] = {}
        for r in rows:
            rate = PriceRate(
                provider=r["provider"],
                model=r["model"],
                version=int(r["version"]),
                input_microusd_per_1m=int(r["input_microusd_per_1m"]),
                output_microusd_per_1m=int(r["output_microusd_per_1m"]),
            )
            new_cache[(rate.provider, rate.model)] = rate
        self._cache = new_cache

    def get_rate(self, provider: str, model: str) -> PriceRate:
        return self._cache.get((provider, model)) or DEFAULT_PRICE

    def worst_case_rate(self, providers: list[str], model: str) -> PriceRate:
        candidates = [self.get_rate(p, model) for p in providers]
        return max(
            candidates,
            key=lambda r: r.input_microusd_per_1m + r.output_microusd_per_1m,
            default=DEFAULT_PRICE,
        )


async def insert_pending_request(
    pool: asyncpg.Pool,
    request_id: uuid.UUID,
    tenant_id: uuid.UUID,
    reserved_tokens: int,
    reserved_cost_microusd: int,
) -> None:
    await pool.execute(
        """
        INSERT INTO requests (
            request_id, tenant_id, status, reserved_tokens, reserved_cost_microusd
        )
        VALUES ($1, $2, 'pending', $3, $4)
        """,
        request_id,
        tenant_id,
        reserved_tokens,
        reserved_cost_microusd,
    )


@dataclass(frozen=True)
class AttemptUsage:
    attempt: int
    provider: str
    model: str
    prompt_tokens: int
    completion_tokens: int
    cost_microusd: int
    price_version: int
    usage_source: str  # 'provider' | 'estimated'


async def settle_request(
    pool: asyncpg.Pool,
    limiter: RedisLimiter,
    request_id: uuid.UUID,
    tenant_id: uuid.UUID,
    final_status: str,
    attempts: list[AttemptUsage],
) -> None:
    total_tokens = sum(a.prompt_tokens + a.completion_tokens for a in attempts)
    total_cost = sum(a.cost_microusd for a in attempts)

    async with pool.acquire() as conn, conn.transaction():
        for att in attempts:
            res = await conn.execute(
                """
                INSERT INTO usage_ledger (
                    request_id, tenant_id, attempt, provider, model,
                    prompt_tokens, completion_tokens, cost_microusd,
                    price_version, usage_source
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                ON CONFLICT (request_id, attempt) DO NOTHING
                """,
                request_id,
                tenant_id,
                att.attempt,
                att.provider,
                att.model,
                att.prompt_tokens,
                att.completion_tokens,
                att.cost_microusd,
                att.price_version,
                att.usage_source,
            )
            if res.endswith("1"):
                GATEWAY_USAGE_TOTAL.labels(source=att.usage_source).inc()

        await conn.execute(
            """
            UPDATE requests
            SET status = $2, updated_at = NOW()
            WHERE request_id = $1
            """,
            request_id,
            final_status,
        )

    await limiter.settle(
        tenant_id=tenant_id,
        request_id=request_id,
        actual_tokens=total_tokens,
        actual_cost_microusd=total_cost,
    )
