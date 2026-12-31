from __future__ import annotations

import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import asyncpg
import redis.asyncio as aioredis
from redis.exceptions import RedisError

from gateway.auth import TenantContext
from gateway.errors import BudgetExhaustedError, RateLimitError, ServiceUnavailableError

_LIMITS_DIR = Path(__file__).parent
_ADMIT_LUA = (_LIMITS_DIR / "admit.lua").read_text(encoding="utf-8")
_SETTLE_LUA = (_LIMITS_DIR / "settle.lua").read_text(encoding="utf-8")


@dataclass(frozen=True)
class AdmissionReservation:
    request_id: uuid.UUID
    tenant_id: uuid.UUID
    reserved_tokens: int
    reserved_cost_microusd: int


class RedisLimiter:
    def __init__(
        self,
        redis_client: aioredis.Redis,
        res_ttl_seconds: int = 86400,
        settled_ttl_seconds: int = 86400,
    ) -> None:
        self._redis = redis_client
        self._res_ttl = res_ttl_seconds
        self._settled_ttl = settled_ttl_seconds
        self._admit_script: Any = self._redis.register_script(_ADMIT_LUA)
        self._settle_script: Any = self._redis.register_script(_SETTLE_LUA)

    @staticmethod
    def budget_key(tenant_id: uuid.UUID) -> str:
        return f"{{{tenant_id}}}:budget"

    @staticmethod
    def reservation_key(tenant_id: uuid.UUID, request_id: uuid.UUID) -> str:
        return f"{{{tenant_id}}}:res:{request_id}"

    @staticmethod
    def settled_key(tenant_id: uuid.UUID, request_id: uuid.UUID) -> str:
        return f"{{{tenant_id}}}:settled:{request_id}"

    async def admit(
        self,
        tenant: TenantContext,
        request_id: uuid.UUID,
        reserved_tokens: int,
        reserved_cost_microusd: int,
    ) -> AdmissionReservation:
        tid = str(tenant.tenant_id)
        try:
            res = await self._admit_script(
                keys=[
                    self.budget_key(tenant.tenant_id),
                    self.reservation_key(tenant.tenant_id, request_id),
                ],
                args=[
                    tid,
                    tenant.rpm_limit,
                    tenant.tpm_limit,
                    tenant.budget_microusd,
                    reserved_tokens,
                    reserved_cost_microusd,
                    self._res_ttl,
                ],
            )
        except RedisError as exc:
            raise ServiceUnavailableError("Rate limiter unavailable (Redis error).") from exc

        admitted = int(res[0])
        reason = res[1].decode() if isinstance(res[1], bytes) else str(res[1])
        retry_after = int(res[2])

        if admitted == 1:
            return AdmissionReservation(
                request_id=request_id,
                tenant_id=tenant.tenant_id,
                reserved_tokens=reserved_tokens,
                reserved_cost_microusd=reserved_cost_microusd,
            )

        if reason == "rpm":
            raise RateLimitError("Requests per minute limit exceeded.", retry_after=retry_after)
        if reason == "tpm":
            raise RateLimitError("Tokens per minute limit exceeded.", retry_after=retry_after)
        if reason == "budget":
            raise BudgetExhaustedError("Tenant budget exhausted.")
        raise ServiceUnavailableError(f"Unknown limiter rejection: {reason}")

    async def settle(
        self,
        tenant_id: uuid.UUID,
        request_id: uuid.UUID,
        actual_tokens: int,
        actual_cost_microusd: int,
    ) -> bool:
        try:
            res = await self._settle_script(
                keys=[
                    self.budget_key(tenant_id),
                    self.reservation_key(tenant_id, request_id),
                    self.settled_key(tenant_id, request_id),
                ],
                args=[
                    str(tenant_id),
                    actual_tokens,
                    actual_cost_microusd,
                    self._settled_ttl,
                ],
            )
            return int(res[0]) == 1
        except RedisError:
            return False

    async def rebuild_budgets_from_postgres(self, pool: asyncpg.Pool) -> int:
        """Rebuild Redis budget totals from Postgres usage_ledger + active pending requests."""
        rows = await pool.fetch(
            """
            SELECT
                t.id AS tenant_id,
                COALESCE(l.ledger_spend, 0) + COALESCE(r.pending_spend, 0) AS total_spend
            FROM tenants t
            LEFT JOIN (
                SELECT tenant_id, SUM(cost_microusd) AS ledger_spend
                FROM usage_ledger
                GROUP BY tenant_id
            ) l ON l.tenant_id = t.id
            LEFT JOIN (
                SELECT tenant_id, SUM(reserved_cost_microusd) AS pending_spend
                FROM requests
                WHERE status = 'pending'
                GROUP BY tenant_id
            ) r ON r.tenant_id = t.id
            """
        )
        pipe = self._redis.pipeline(transaction=True)
        for row in rows:
            pipe.set(self.budget_key(row["tenant_id"]), int(row["total_spend"]))
        await pipe.execute()
        return len(rows)

    async def check_health(self) -> bool:
        try:
            return bool(await self._redis.ping())
        except RedisError:
            return False
