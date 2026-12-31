from __future__ import annotations

import hashlib
import hmac
import secrets
import time
import uuid
from dataclasses import dataclass

import asyncpg

from gateway.errors import AuthenticationError

KEY_PREFIX_TAG = "gw_"


@dataclass(frozen=True)
class TenantContext:
    tenant_id: uuid.UUID
    tenant_name: str
    rpm_limit: int
    tpm_limit: int
    budget_microusd: int


@dataclass
class _CachedKey:
    tenant: TenantContext
    key_hmac: bytes
    expires_at: float


def generate_api_key(pepper: str) -> tuple[str, str, bytes]:
    """Generate a gw_<prefix>_<secret> key with >=256 random bits and its HMAC-SHA256."""
    prefix = secrets.token_hex(6)
    secret = secrets.token_urlsafe(32)  # 256 bits of entropy
    full_key = f"{KEY_PREFIX_TAG}{prefix}_{secret}"
    return full_key, prefix, compute_key_hmac(pepper, full_key)


def compute_key_hmac(pepper: str, full_key: str) -> bytes:
    return hmac.new(
        pepper.encode("utf-8"),
        full_key.encode("utf-8"),
        hashlib.sha256,
    ).digest()


def parse_api_key(raw_key: str) -> tuple[str, str] | None:
    if not raw_key.startswith(KEY_PREFIX_TAG):
        return None
    rest = raw_key[len(KEY_PREFIX_TAG) :]
    parts = rest.split("_", 1)
    if len(parts) != 2 or not parts[0] or not parts[1]:
        return None
    return parts[0], raw_key


class Authenticator:
    def __init__(
        self,
        pool: asyncpg.Pool,
        pepper: str,
        cache_ttl_seconds: float = 15.0,
    ) -> None:
        self._pool = pool
        self._pepper = pepper
        self._cache_ttl = cache_ttl_seconds
        self._cache: dict[str, _CachedKey] = {}

    def invalidate_prefix(self, prefix: str) -> None:
        self._cache.pop(prefix, None)

    def clear_cache(self) -> None:
        self._cache.clear()

    async def authenticate(self, authorization_header: str | None) -> TenantContext:
        if not authorization_header:
            raise AuthenticationError("Missing Authorization header.")
        scheme, _, token = authorization_header.partition(" ")
        if scheme.lower() != "bearer" or not token.strip():
            raise AuthenticationError("Invalid Authorization header format.")

        parsed = parse_api_key(token.strip())
        if parsed is None:
            raise AuthenticationError("Malformed API key.")
        prefix, full_key = parsed
        candidate_hmac = compute_key_hmac(self._pepper, full_key)

        now = time.monotonic()
        cached = self._cache.get(prefix)
        if cached is not None and cached.expires_at > now:
            if hmac.compare_digest(cached.key_hmac, candidate_hmac):
                return cached.tenant
            raise AuthenticationError("Invalid API key.")

        row = await self._pool.fetchrow(
            """
            SELECT
                k.key_hmac,
                k.revoked_at,
                t.id AS tenant_id,
                t.name AS tenant_name,
                t.rpm_limit,
                t.tpm_limit,
                t.budget_microusd
            FROM api_keys k
            JOIN tenants t ON t.id = k.tenant_id
            WHERE k.prefix = $1
            """,
            prefix,
        )
        if row is None or row["revoked_at"] is not None:
            self._cache.pop(prefix, None)
            raise AuthenticationError("Invalid or revoked API key.")

        stored_hmac = bytes(row["key_hmac"])
        if not hmac.compare_digest(stored_hmac, candidate_hmac):
            raise AuthenticationError("Invalid API key.")

        tenant = TenantContext(
            tenant_id=row["tenant_id"],
            tenant_name=row["tenant_name"],
            rpm_limit=int(row["rpm_limit"]),
            tpm_limit=int(row["tpm_limit"]),
            budget_microusd=int(row["budget_microusd"]),
        )
        self._cache[prefix] = _CachedKey(
            tenant=tenant,
            key_hmac=stored_hmac,
            expires_at=now + self._cache_ttl,
        )
        return tenant


async def create_tenant(
    pool: asyncpg.Pool,
    name: str,
    rpm_limit: int,
    tpm_limit: int,
    budget_microusd: int,
) -> uuid.UUID:
    tenant_id = uuid.uuid4()
    await pool.execute(
        """
        INSERT INTO tenants (id, name, rpm_limit, tpm_limit, budget_microusd)
        VALUES ($1, $2, $3, $4, $5)
        """,
        tenant_id,
        name,
        rpm_limit,
        tpm_limit,
        budget_microusd,
    )
    return tenant_id


async def issue_api_key(
    pool: asyncpg.Pool,
    pepper: str,
    tenant_id: uuid.UUID,
) -> tuple[uuid.UUID, str, str]:
    key_id = uuid.uuid4()
    full_key, prefix, key_hmac = generate_api_key(pepper)
    await pool.execute(
        """
        INSERT INTO api_keys (id, tenant_id, prefix, key_hmac)
        VALUES ($1, $2, $3, $4)
        """,
        key_id,
        tenant_id,
        prefix,
        key_hmac,
    )
    return key_id, prefix, full_key


async def revoke_api_key(pool: asyncpg.Pool, prefix: str) -> bool:
    result = await pool.execute(
        """
        UPDATE api_keys
        SET revoked_at = NOW()
        WHERE prefix = $1 AND revoked_at IS NULL
        """,
        prefix,
    )
    return bool(result.endswith("1"))
