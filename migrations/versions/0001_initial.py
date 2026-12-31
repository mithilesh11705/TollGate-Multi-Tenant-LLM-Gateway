"""Initial TokenGate schema

Revision ID: 0001_initial
Revises:
Create Date: 2026-12-31
"""
from __future__ import annotations

from alembic import op

revision = "0001_initial"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE tenants (
            id UUID PRIMARY KEY,
            name TEXT NOT NULL UNIQUE,
            rpm_limit INTEGER NOT NULL,
            tpm_limit INTEGER NOT NULL,
            budget_microusd BIGINT NOT NULL,
            period_start TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            period_end TIMESTAMPTZ NOT NULL DEFAULT (NOW() + INTERVAL '30 days'),
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );

        CREATE TABLE api_keys (
            id UUID PRIMARY KEY,
            tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
            prefix TEXT NOT NULL UNIQUE,
            key_hmac BYTEA NOT NULL,
            revoked_at TIMESTAMPTZ NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
        CREATE INDEX idx_api_keys_tenant ON api_keys(tenant_id);

        CREATE TABLE prices (
            id SERIAL PRIMARY KEY,
            provider TEXT NOT NULL,
            model TEXT NOT NULL,
            version INTEGER NOT NULL DEFAULT 1,
            input_microusd_per_1m BIGINT NOT NULL,
            output_microusd_per_1m BIGINT NOT NULL,
            effective_from TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            UNIQUE (provider, model, version)
        );

        CREATE TABLE requests (
            request_id UUID PRIMARY KEY,
            tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
            status TEXT NOT NULL CHECK (status IN ('pending', 'completed', 'failed', 'recovered')),
            reserved_tokens INTEGER NOT NULL,
            reserved_cost_microusd BIGINT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
        CREATE INDEX idx_requests_status_created ON requests(status, created_at);
        CREATE INDEX idx_requests_tenant_created ON requests(tenant_id, created_at);

        CREATE TABLE usage_ledger (
            id BIGSERIAL PRIMARY KEY,
            request_id UUID NOT NULL REFERENCES requests(request_id) ON DELETE CASCADE,
            tenant_id UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
            attempt INTEGER NOT NULL,
            provider TEXT NOT NULL,
            model TEXT NOT NULL,
            prompt_tokens INTEGER NOT NULL,
            completion_tokens INTEGER NOT NULL,
            cost_microusd BIGINT NOT NULL,
            price_version INTEGER NOT NULL,
            usage_source TEXT NOT NULL CHECK (usage_source IN ('provider', 'estimated')),
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            UNIQUE (request_id, attempt)
        );
        CREATE INDEX idx_usage_ledger_tenant ON usage_ledger(tenant_id, created_at);

        INSERT INTO prices (provider, model, version, input_microusd_per_1m, output_microusd_per_1m)
        VALUES
            ('mock-openai', 'gpt-4o-mini', 1, 150000, 600000),
            ('mock-openai', 'gpt-4o', 1, 2500000, 10000000),
            ('mock-other', 'claude-3-5-haiku', 1, 250000, 1250000),
            ('mock-other', 'gpt-4o-mini', 1, 250000, 1250000);
        """
    )


def downgrade() -> None:
    op.execute(
        """
        DROP TABLE IF EXISTS usage_ledger;
        DROP TABLE IF EXISTS requests;
        DROP TABLE IF EXISTS prices;
        DROP TABLE IF EXISTS api_keys;
        DROP TABLE IF EXISTS tenants;
        """
    )
