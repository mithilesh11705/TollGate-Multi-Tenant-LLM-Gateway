from __future__ import annotations

import asyncpg
import httpx
import openai

from gateway.auth import create_tenant, generate_api_key, issue_api_key, revoke_api_key
from tests.conftest import PEPPER


def test_key_entropy_and_format() -> None:
    full_key, prefix, key_hmac = generate_api_key(PEPPER)
    assert full_key.startswith(f"gw_{prefix}_")
    secret_part = full_key.split("_", 2)[2]
    # 32 random bytes base64url-encoded is 43 chars
    assert len(secret_part) >= 43
    assert len(key_hmac) == 32


async def test_openai_sdk_and_revocation(
    pg_pool: asyncpg.Pool, gateway_client: httpx.AsyncClient
) -> None:
    tenant_id = await create_tenant(
        pg_pool, "sdk-tenant", rpm_limit=100, tpm_limit=50000, budget_microusd=1_000_000
    )
    _, prefix, api_key = await issue_api_key(pg_pool, PEPPER, tenant_id)

    client = openai.AsyncOpenAI(
        api_key=api_key,
        base_url="http://gateway/v1",
        http_client=gateway_client,
    )

    resp = await client.chat.completions.create(
        model="gpt-4o-mini",
        messages=[{"role": "user", "content": "Say hello"}],
        max_tokens=8,
    )
    assert resp.choices[0].message.content
    assert resp.usage is not None
    assert resp.usage.prompt_tokens > 0

    # Streaming via official OpenAI SDK
    stream = await client.chat.completions.create(
        model="gpt-4o-mini",
        messages=[{"role": "user", "content": "Stream hello"}],
        max_tokens=8,
        stream=True,
    )
    chunks = [chunk async for chunk in stream]
    assert len(chunks) >= 2

    # Revoke key and wait past short auth cache TTL (0.5s in test)
    assert await revoke_api_key(pg_pool, prefix)
    import asyncio
    await asyncio.sleep(0.6)

    r_unauth = await gateway_client.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {api_key}"},
        json={"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "hi"}]},
    )
    assert r_unauth.status_code == 401
    err = r_unauth.json()["error"]
    assert err["code"] == "invalid_api_key"
