from __future__ import annotations

import asyncio
import os
import random
import sys
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import asyncpg
import httpx
import redis.asyncio as aioredis

from gateway.auth import create_tenant, issue_api_key

GATEWAY_URL = os.getenv("GATEWAY_URL", "http://localhost:8080")
MOCK_URL = os.getenv("MOCK_URL", "http://localhost:8001")
POSTGRES_DSN = os.getenv(
    "POSTGRES_DSN", "postgresql://tokengate:tokengate@localhost:5433/tokengate"
)
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6380/0")
PEPPER = os.getenv("API_KEY_PEPPER", "dev-pepper-replace-with-32-byte-random-hex")
TOTAL_REQUESTS = int(os.getenv("RECONCILE_REQUESTS", "10000"))
CONCURRENCY = int(os.getenv("RECONCILE_CONCURRENCY", "100"))


async def main() -> int:
    pg_pool = await asyncpg.create_pool(POSTGRES_DSN, min_size=5, max_size=20)
    redis_client = aioredis.from_url(REDIS_URL, decode_responses=False)
    assert pg_pool is not None

    try:
        # Clean state for deterministic proof
        await pg_pool.execute("TRUNCATE usage_ledger, requests, api_keys, tenants CASCADE")
        await redis_client.flushdb()

        async with httpx.AsyncClient(timeout=30.0) as client:
            await client.delete(f"{MOCK_URL}/admin/usage")

            # Tenant 1: High limits for 10k mixed-workload reconciliation
            t1_id = await create_tenant(
                pg_pool,
                "reconcile-main",
                rpm_limit=1_000_000,
                tpm_limit=100_000_000,
                budget_microusd=100_000_000_000,
            )
            _, _, t1_key = await issue_api_key(pg_pool, PEPPER, t1_id)

            # Tenant 2: Tight RPM limit (50 RPM) to verify 0 over-admissions in 60s windows
            t2_id = await create_tenant(
                pg_pool,
                "reconcile-capped",
                rpm_limit=50,
                tpm_limit=1_000_000,
                budget_microusd=100_000_000,
            )
            _, _, t2_key = await issue_api_key(pg_pool, PEPPER, t2_id)

            sem = asyncio.Semaphore(CONCURRENCY)

            async def send_one(idx: int) -> None:
                async with sem:
                    req_id = str(uuid.uuid4())
                    is_capped = idx < 150
                    key = t2_key if is_capped else t1_key
                    mode = idx % 10
                    headers = {
                        "Authorization": f"Bearer {key}",
                        "X-Request-ID": req_id,
                    }
                    payload = {
                        "model": "gpt-4o-mini",
                        "messages": [{"role": "user", "content": f"Reconcile request {idx}"}],
                        "max_tokens": 8,
                    }

                    if mode in (0, 1, 2, 3, 4):
                        # Streaming with usage
                        payload["stream"] = True
                        payload["stream_options"] = {"include_usage": True}
                        async with client.stream(
                            "POST",
                            f"{GATEWAY_URL}/v1/chat/completions",
                            headers=headers,
                            json=payload,
                        ) as r:
                            await r.aread()
                    elif mode == 5:
                        # Streaming with client disconnect after first chunk
                        payload["stream"] = True
                        async with client.stream(
                            "POST",
                            f"{GATEWAY_URL}/v1/chat/completions",
                            headers=headers,
                            json=payload,
                        ) as r:
                            async for _ in r.aiter_bytes():
                                break
                    elif mode == 6:
                        # Upstream 503 triggering retry + fallback to Provider B
                        headers["X-Mock-Error-Status"] = "503" if random.random() < 0.5 else "200"
                        await client.post(
                            f"{GATEWAY_URL}/v1/chat/completions", headers=headers, json=payload
                        )
                    else:
                        # Non-streaming
                        await client.post(
                            f"{GATEWAY_URL}/v1/chat/completions", headers=headers, json=payload
                        )

            print(f"Sending {TOTAL_REQUESTS} mixed requests to {GATEWAY_URL}...")
            await asyncio.gather(*(send_one(i) for i in range(TOTAL_REQUESTS)))
            # Allow any disconnected drain tasks to finish settling
            await asyncio.sleep(2.0)

            mock_resp = await client.get(f"{MOCK_URL}/admin/usage")
            mock_resp.raise_for_status()
            mock_records = mock_resp.json()["records"]

        # 1. Full outer join mock_usage_log vs usage_ledger
        mock_by_key: dict[tuple[str, int], dict[str, int]] = {}
        for rec in mock_records:
            k = (rec["request_id"], int(rec["attempt"]))
            mock_by_key[k] = {
                "prompt_tokens": int(rec["prompt_tokens"]),
                "completion_tokens": int(rec["completion_tokens"]),
            }

        ledger_rows = await pg_pool.fetch(
            """
            SELECT request_id::text, attempt, prompt_tokens, completion_tokens,
                   cost_microusd, usage_source, tenant_id
            FROM usage_ledger
            """
        )

        ledger_by_key: dict[tuple[str, int], dict[str, object]] = {}
        duplicates = 0
        estimated_count = 0
        token_mismatches = 0

        for row in ledger_rows:
            k = (row["request_id"], int(row["attempt"]))
            if k in ledger_by_key:
                duplicates += 1
            ledger_by_key[k] = dict(row)
            if row["usage_source"] == "estimated":
                estimated_count += 1
            elif k in mock_by_key:
                m = mock_by_key[k]
                if (
                    int(row["prompt_tokens"]) != m["prompt_tokens"]
                    or int(row["completion_tokens"]) != m["completion_tokens"]
                ):
                    token_mismatches += 1

        missing_in_ledger = set(mock_by_key.keys()) - set(ledger_by_key.keys())
        extra_in_ledger = {
            k for k, v in ledger_by_key.items() if v["usage_source"] == "provider"
        } - set(mock_by_key.keys())

        # 2. Redis spend == Postgres ledger spend per tenant
        redis_mismatches = 0
        tenant_sums = await pg_pool.fetch(
            """
            SELECT t.id, COALESCE(SUM(u.cost_microusd), 0) AS ledger_cost
            FROM tenants t
            LEFT JOIN usage_ledger u ON u.tenant_id = t.id
            GROUP BY t.id
            """
        )
        for ts in tenant_sums:
            tid = ts["id"]
            pg_cost = int(ts["ledger_cost"])
            raw_redis = await redis_client.get(f"{{{tid}}}:budget")
            redis_cost = int(raw_redis) if raw_redis is not None else 0
            if pg_cost != redis_cost:
                redis_mismatches += 1
                print(
                    f"REDIS MISMATCH tenant={tid}: pg={pg_cost} redis={redis_cost}",
                    file=sys.stderr,
                )

        # 3. Audit every 60-second window of admissions for capped tenant
        over_admissions = await pg_pool.fetchval(
            """
            SELECT COUNT(*) FROM (
                SELECT r1.request_id, COUNT(r2.request_id) AS window_cnt
                FROM requests r1
                JOIN requests r2
                  ON r2.tenant_id = r1.tenant_id
                 AND r2.created_at BETWEEN r1.created_at - INTERVAL '60 seconds' AND r1.created_at
                WHERE r1.tenant_id = $1
                GROUP BY r1.request_id
                HAVING COUNT(r2.request_id) > 50
            ) sub
            """,
            t2_id,
        )

        print("\n=== TokenGate Reconciliation Report ===")
        print(f"Mock records:         {len(mock_by_key)}")
        print(f"Ledger rows:          {len(ledger_rows)}")
        print(f"Missing in ledger:    {len(missing_in_ledger)}")
        print(f"Extra in ledger:      {len(extra_in_ledger)}")
        print(f"Duplicates:           {duplicates}")
        print(f"Token mismatches:     {token_mismatches}")
        print(f"Estimated-usage rows: {estimated_count}")
        print(f"Redis mismatches:     {redis_mismatches}")
        print(f"Over-admissions:      {over_admissions}")

        failed = (
            len(missing_in_ledger) > 0
            or len(extra_in_ledger) > 0
            or duplicates > 0
            or token_mismatches > 0
            or redis_mismatches > 0
            or int(over_admissions or 0) > 0
        )
        return 1 if failed else 0
    finally:
        await redis_client.aclose()
        await pg_pool.close()


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
