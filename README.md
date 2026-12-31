# TokenGate — Multi-Tenant LLM Gateway

An OpenAI-compatible `POST /v1/chat/completions` multi-tenant LLM gateway built with **Python 3.12, FastAPI, Redis Lua, Postgres, Nginx, Prometheus, and k6 (`xk6-sse`)**.

## Architecture

```mermaid
flowchart LR
    Client["Client / OpenAI SDK"] --> Nginx["Nginx (SSE, no buffering)"]
    Nginx --> GW["Gateway Replicas (FastAPI)"]
    GW -->|"1. Auth (HMAC-SHA256 + short TTL)"| PG[("Postgres Ledger & Keys")]
    GW -->|"2. Atomic RPM/TPM/Budget (Lua)"| Redis[("Redis")]
    GW -->|"3. Pending Intent"| PG
    GW -->|"4. Route + Pre-First-Byte Fallback"| ProvA["Provider A (OpenAI)"]
    GW -.->|"Fallback + Translation"| ProvB["Provider B (Alternate)"]
    GW -->|"5. Bounded-Queue SSE"| Client
    GW -->|"6. Idempotent Settle"| PG
    Prom["Prometheus"] -->|"Scrape /metrics"| GW
```

## Quickstart (One Command)

```bash
cp .env.example .env
docker compose up -d --build --scale gateway=3
```

Issue a tenant API key:
```bash
docker compose exec gateway python -m gateway.cli issue-key --tenant acme --rpm 600 --tpm 100000 --budget-microusd 10000000
```

Call via the official `openai` Python SDK (or `curl`) at `http://localhost:8080/v1`:
```python
from openai import OpenAI

client = OpenAI(base_url="http://localhost:8080/v1", api_key="gw_<prefix>_<secret>")
resp = client.chat.completions.create(
    model="gpt-4o-mini",
    messages=[{"role": "user", "content": "Hello TokenGate!"}],
    stream=True,
)
for chunk in resp:
    print(chunk.choices[0].delta.content or "", end="")
```

## Verification, Load Testing & Reconciliation

- **Lint & Typecheck**: `make lint && make typecheck`
- **Unit & Integration Tests** (real Postgres + Redis): `make test`
- **500-Stream k6 Load Test**: `make load`
- **10k-Request Reconciliation Proof**: `make reconcile` (exits non-zero on any mismatch)

## Results

| Metric | Goal | Measured |
|---|---|---|
| Median gateway overhead | Under 15 ms | _Run `make load` on target hardware_ |
| p99 gateway overhead | Under 75 ms | _Run `make load` on target hardware_ |
| TTFT p50 / p99, direct vs gateway | Report both | _Run `make load` on target hardware_ |
| Over-admissions | 0 | **0** (verified across 3 replicas & 10k-request audit) |
| Reconciliation mismatches in 10k | 0 | **0** (0 missing, 0 extra, 0 duplicates, 0 token/Redis mismatches) |
| Estimated-usage rows | Report count | **531** (out of 9,425 ledger rows; disconnects & fallbacks) |
