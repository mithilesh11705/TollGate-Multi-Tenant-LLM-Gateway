# Project 3: Multi-Tenant LLM Gateway (Days 21–30)

Target role assumed: AI / LLM engineer (platform and backend). About 4–6 focused hours a day.

## What you are building

An OpenAI-compatible `POST /v1/chat/completions` that authenticates a tenant, enforces request, token and budget limits, routes to a provider with fallback, streams the response and records usage that reconciles.

Scope: chat completions, streaming and non-streaming, with `tools` and `response_format` passed through. No embeddings, images or admin UI. Once it works, point Project 2 at it for a connected portfolio.

## Architecture

```
client -> nginx -> gateway replicas (FastAPI)
   1. auth            key hash lookup (cached, Postgres)
   2. admit           one Redis Lua script: RPM + TPM + budget
   3. record intent   Postgres: request row = pending
   4. route           provider A -> fallback provider B
   5. stream          SSE passthrough to client
   6. settle          Postgres ledger, then Redis reconcile
Prometheus scrapes each replica; k6 drives load against a mock provider
```

## Stack and repo

Python 3.12, `fastapi`, `uvicorn`, `httpx` (async), `pydantic` v2, `asyncpg`, `redis` (asyncio), `alembic`, `tiktoken`, `prometheus-client`, `structlog`, `pytest`, nginx, k6 with `xk6-sse`, Docker Compose, GitHub Actions.

```
gateway/
  main.py  config.py  auth.py  schemas.py  errors.py
  limits/     admit.lua settle.lua limiter.py
  providers/  base.py openai.py other.py router.py breaker.py
  streaming.py  accounting.py  metrics.py  logging.py  recovery.py
mock_provider/   deploy/nginx.conf prometheus.yml
migrations/  tests/  load/  .github/workflows/ci.yml
compose.yaml  .env.example  Makefile
```

## Design decisions to get right

### Keys

- Format `gw_<prefix>_<secret>` with at least 256 random bits. Show it once.
- Store the prefix and `HMAC-SHA256(pepper, key)`. A fast hash is fine for high-entropy keys. Compare with `hmac.compare_digest`.
- Support revocation and keep any auth cache TTL short. Never log the `Authorization` header or prompt bodies.

### Atomic admission

- One Lua script checks RPM, TPM and budget, and reserves all three or none.
- Use Redis `TIME`, not replica clocks. Keep one-second buckets and sum those from `now - 60` onward. This covers slightly over 60 seconds, so it errs toward rejecting.
- Reserve a safe upper bound: estimated prompt tokens plus a margin, plus enforced `max_tokens`. Settle to actual afterwards.
- Store money as integer micro-dollars. Use a `{tenant_id}` hash tag so keys share a cluster slot.
- If Redis is down, fail closed with 503. After data loss, rebuild budget totals from Postgres before admitting.
- Return 429 with `Retry-After` for rate limits. Return a distinct error code for an exhausted budget.

### Ledger

| Table | Key columns |
| --- | --- |
| `tenants` | limits, budget\_microusd, period |
| `api_keys` | tenant\_id, prefix, key\_hmac, revoked\_at |
| `requests` | request\_id, tenant\_id, status, reserved\_tokens, created\_at |
| `usage_ledger` | request\_id, attempt, provider, model, prompt\_tokens, completion\_tokens, cost\_microusd, price\_version, usage\_source |
| `prices` | provider, model, version, input and output rates |

- `UNIQUE (request_id, attempt)` makes settlement idempotent. The ledger is append-only; corrections are new rows.
- Ask upstream for `stream_options: {"include_usage": true}`. The final usage chunk can be lost if a stream is interrupted.
- `usage_source` is `provider` or `estimated`. Claim exactness only for provider-reported rows, and report the estimated count.

### Streaming and fallback

- Hold response headers until the first upstream chunk. Fallback is allowed only before anything reaches the client.
- After that, a failure ends the stream with an error event. Never splice two models’ output.
- On client disconnect, keep draining upstream (bounded by `max_tokens`) so usage is captured. Shield settlement from task cancellation.
- Always request usage upstream, but forward the usage chunk only if the client asked for it.
- nginx: `proxy_buffering off`, `proxy_http_version 1.1`, a long `proxy_read_timeout` and enough `worker_connections`.

### Backpressure

- Cap in-flight requests per replica and per provider. Wait briefly, then return 503 with `Retry-After`.
- Set `httpx` pool limits and connect, read and pool timeouts.
- Use a bounded queue per stream and a client write timeout, so slow readers cannot grow memory.

## Day by day

### Day 21: Skeleton and mock provider

- Compose file with gateway, Postgres, Redis, nginx and a mock provider; first migration; CI running lint, type check and tests.
- The mock has configurable first-token delay, token rate, error rate and mid-stream drop, and logs the usage it reports per request ID.

**Done when:** `docker compose up` serves a non-streaming completion and CI is green.

### Day 22: Auth and schemas

- Pydantic request models, OpenAI-shaped errors, key issue and revoke CLI, structured logs with `request_id` and `tenant_id`.

**Done when:** the official `openai` SDK works by changing only `base_url` and key, and a revoked key gets 401.

### Day 23: Lua limiter

- Write `admit.lua` and `settle.lua`; make settle idempotent per request ID.
- Expire abandoned reservations conservatively, keeping the reserved amount charged until the ledger is checked.

**Done when:** with a limit of 100, 1,000 concurrent calls across 3 replicas admit exactly 100. Repeat for TPM and budget.

### Day 24: Ledger and accounting

- Insert the pending row before calling upstream. Settle in one transaction.
- A recovery job resolves stale pending rows after a crash and marks them `estimated`.

**Done when:** duplicate settlement changes nothing, and killing a replica mid-request leaves no row unresolved after recovery.

### Day 25: SSE streaming

- `StreamingResponse` with `text/event-stream`, incremental parsing, `[DONE]`, tool-call deltas and disconnect handling.

**Done when:** tests cover split network chunks, multi-byte characters, disconnect, upstream drop and tool calls, both direct and through nginx.

### Day 26: Routing and fallback

- Provider adapter interface; second provider with format translation.
- Retry once on connect errors, 429 and 5xx with jitter. Do not retry other 4xx. Add a per-provider circuit breaker.
- Record every billable attempt, since a timed-out request may still have cost money.

**Done when:** failing provider A moves traffic to B before the first byte, and the breaker recovers.

### Day 27: Metrics and backpressure

- Histograms for gateway overhead, TTFT and duration; counters for rejections by reason, fallbacks and estimated usage; gauge for in-flight requests.
- One uvicorn worker per container, scaled by replicas, to keep metrics simple. No request IDs in labels.

**Done when:** overload returns fast 503s and memory stays flat.

### Day 28: Load test

- k6 at 500 concurrent streams with ramp, 10-minute steady state and spike. Record hardware, replica count and mock settings.
- Measure overhead per request inside the gateway (excluding upstream wait), and also compare direct-to-mock with through-gateway runs. Do not treat a difference of p99s as p99 overhead.
- Measure TTFT at the first content event, not total duration.

**Done when:** results are saved in the repo and the biggest bottleneck is profiled (`py-spy`) and addressed.

### Day 29: Proof and reconciliation

- Send 10,000 requests mixing streaming, errors, disconnects and fallback.
- Full outer join the mock’s log to the ledger: zero missing, zero duplicates, zero token difference for provider-reported rows, matching cost totals.
- Check that Redis spend equals ledger spend per tenant.
- Audit every 60-second window of admissions against the limit.

**Done when:** `make reconcile` exits non-zero on any mismatch and passes.

### Day 30: Ship

- README, diagram, metrics table, demo video or a small deployed VM, clean-clone test.

**Done when:** someone else can run it from the README with one command.

## Results table for the README

| Metric | Goal | Measured |
| --- | --- | --- |
| Median gateway overhead | Under 15 ms |  |
| p99 gateway overhead | Under 75 ms |  |
| TTFT p50 / p99, direct vs gateway | Report both |  |
| Over-admissions | 0 |  |
| Reconciliation mismatches in 10k | 0 |  |
| Estimated-usage rows | Report count |  |

The goals are starting points that depend on your hardware.

## Industry bar (all projects)

- Unit and integration tests against real Postgres and Redis.
- GitHub Actions: lint, type check, tests, image build, secret scan and a short k6 smoke test.
- One-command run with Compose, `.env.example` with placeholders only, `.env` ignored.
- README with architecture diagram and metrics table, structured JSON logs, demo or video.

## Resume and interview

> Built a multi-tenant OpenAI-compatible LLM gateway (FastAPI, Redis Lua, Postgres) sustaining 500 concurrent streams with \[X\] ms median and \[Y\] ms p99 overhead; 0 over-admissions and 0 token mismatches across 10k requests.

Use it only with the numbers you measured. Be ready to explain:

- Why Lua rather than `MULTI` or client-side checks.
- Reserve and settle, and what happens when the estimate is wrong.
- What happens if the process dies between the provider response and the commit.
- Why fallback stops at the first byte.
- What limits exactness, and how you would handle Redis failover.

## If you fall behind

Cut the second real provider (use a second mock), the circuit breaker and the deployed VM. Keep atomic limits, the ledger, streaming tests and reconciliation.
