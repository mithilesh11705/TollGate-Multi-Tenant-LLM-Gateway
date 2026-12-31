from __future__ import annotations

import argparse
import asyncio
import json
import sys
import uuid

import asyncpg

from gateway.auth import create_tenant, issue_api_key, revoke_api_key
from gateway.config import get_settings


async def _run(args: argparse.Namespace) -> int:
    settings = get_settings()
    pool = await asyncpg.create_pool(settings.postgres_dsn, min_size=1, max_size=2)
    assert pool is not None
    try:
        if args.command == "issue-key":
            row = await pool.fetchrow("SELECT id FROM tenants WHERE name = $1", args.tenant)
            if row is None:
                tenant_id = await create_tenant(
                    pool,
                    name=args.tenant,
                    rpm_limit=args.rpm,
                    tpm_limit=args.tpm,
                    budget_microusd=args.budget_microusd,
                )
            else:
                tenant_id = row["id"]
            key_id, prefix, full_key = await issue_api_key(
                pool, settings.api_key_pepper, tenant_id
            )
            print(
                json.dumps(
                    {
                        "tenant_id": str(tenant_id),
                        "key_id": str(key_id),
                        "prefix": prefix,
                        "api_key": full_key,
                        "note": "Store this key now; it will not be shown again.",
                    },
                    indent=2,
                )
            )
            return 0

        if args.command == "revoke-key":
            revoked = await revoke_api_key(pool, args.prefix)
            if not revoked:
                print(f"Key prefix {args.prefix!r} not found or already revoked.", file=sys.stderr)
                return 1
            print(json.dumps({"prefix": args.prefix, "status": "revoked"}))
            return 0

        if args.command == "set-limits":
            tid = uuid.UUID(args.tenant_id)
            await pool.execute(
                """
                UPDATE tenants
                SET rpm_limit = COALESCE($2, rpm_limit),
                    tpm_limit = COALESCE($3, tpm_limit),
                    budget_microusd = COALESCE($4, budget_microusd)
                WHERE id = $1
                """,
                tid,
                args.rpm,
                args.tpm,
                args.budget_microusd,
            )
            print(json.dumps({"tenant_id": str(tid), "status": "updated"}))
            return 0
        return 1
    finally:
        await pool.close()


def main() -> None:
    parser = argparse.ArgumentParser(prog="gateway.cli", description="TokenGate Key & Tenant CLI")
    sub = parser.add_subparsers(dest="command", required=True)

    p_issue = sub.add_parser("issue-key", help="Create tenant (if needed) and issue an API key")
    p_issue.add_argument("--tenant", required=True, help="Tenant name")
    p_issue.add_argument("--rpm", type=int, default=600, help="Requests per minute limit")
    p_issue.add_argument("--tpm", type=int, default=100000, help="Tokens per minute limit")
    p_issue.add_argument(
        "--budget-microusd", type=int, default=10_000_000, help="Budget in micro-dollars"
    )

    p_revoke = sub.add_parser("revoke-key", help="Revoke an API key by prefix")
    p_revoke.add_argument("--prefix", required=True, help="Key prefix")

    p_limits = sub.add_parser("set-limits", help="Update tenant limits")
    p_limits.add_argument("--tenant-id", required=True)
    p_limits.add_argument("--rpm", type=int, default=None)
    p_limits.add_argument("--tpm", type=int, default=None)
    p_limits.add_argument("--budget-microusd", type=int, default=None)

    args = parser.parse_args()
    raise SystemExit(asyncio.run(_run(args)))


if __name__ == "__main__":
    main()
