# TokenGate — Interview & Architecture Deep-Dive Guide

## 1. What the Project Does
**TokenGate** is an OpenAI-compatible (`POST /v1/chat/completions`) multi-tenant LLM gateway that sits between client applications (including the official `openai` Python SDK) and upstream LLM providers.

For every incoming request, TokenGate executes a 6-stage pipeline:
1. **Authenticate** (`gateway/auth.py`): Validates `gw_<prefix>_<secret>` API keys via `HMAC-SHA256` and short-TTL caching with revocation support.
2. **Admit Atomically** (`gateway/limits/admit.lua`, `limiter.py`): Checks and reserves **RPM**, **TPM**, and **integer micro-dollar budget** in a single Redis Lua script using Redis server `TIME`.
3. **Record Intent** (`gateway/accounting.py`): Writes a `pending` row to Postgres `requests` before calling any upstream provider.
4. **Route with Fallback** (`gateway/providers/router.py`, `breaker.py`): Retries transient failures (`429`, `5xx`, connect/timeout) once with jitter and falls back from Provider A (`OpenAIAdapter`) to Provider B (`OtherProviderAdapter` with `/v1/messages` schema translation) **only before the first byte** reaches the client.
5. **Stream SSE** (`gateway/streaming.py`): Buffers response headers until the first upstream chunk, streams `text/event-stream` through a bounded `asyncio.Queue`, and drains upstream on client disconnect so usage is still captured.
6. **Settle & Reconcile** (`gateway/accounting.py`, `settle.lua`, `recovery.py`): Writes idempotent rows to Postgres `usage_ledger` (`UNIQUE (request_id, attempt)`), reconciles Redis reservations, and recovers stale `pending` rows after crashes.

---

## 2. Why You Built It
Direct calls from multiple services or tenants to LLM providers break down in production:
- **No tenant isolation**: One noisy tenant can exhaust shared provider rate limits or spend an entire monthly budget in minutes.
- **Race conditions under concurrency**: Non-atomic read-check-write rate limiters over-admit when multiple gateway replicas handle concurrent bursts.
- **Streaming accounting gaps**: SSE streams can drop mid-flight, clients can disconnect early, and `stream_options.include_usage` can be lost—causing silent billing leaks.
- **Provider fragility**: Upstream `5xx`s or timeouts need automatic fallback without ever splicing two different models' outputs into the same stream.

TokenGate solves these with deterministic, auditable admission and settlement guarantees.

---

## 3. Technologies Used
- **Runtime & API**: Python 3.12, FastAPI, Uvicorn (`1` worker per container, scaled horizontally), `httpx` (async with explicit connection pool limits & timeouts), Pydantic v2.
- **State & Persistence**:
  - **Postgres 16** (`asyncpg`, `alembic`, `psycopg`): Source-of-truth for `tenants`, `api_keys`, `prices`, `requests`, and append-only `usage_ledger`.
  - **Redis 7** (`redis.asyncio`, Lua scripting): Atomic sliding-window RPM/TPM + micro-dollar budget enforcement.
- **Tokenization & Observability**: `tiktoken` (`cl100k_base` fallback estimation), `prometheus-client` (`/metrics`), `structlog` (JSON logs with `request_id` and `tenant_id`, redacting `Authorization` and prompt bodies).
- **Proxy, Testing & CI**: `nginx` (`proxy_buffering off`, HTTP/1.1 keepalive), `pytest` + `pytest-asyncio`, `ruff`, `mypy` (strict), Docker Compose, `k6` (`xk6-sse`), GitHub Actions (with TruffleHog secret scan).

---

## 4. Your Contribution
Designed and implemented the entire system end-to-end:
- Auth & key lifecycle (`gw_<prefix>_<secret>`, 256-bit secret generation, `HMAC-SHA256` + `hmac.compare_digest`, CLI `issue-key` / `revoke-key` / `set-limits`).
- Atomic Redis Lua admission (`admit.lua`) and idempotent settlement (`settle.lua`), plus Postgres-to-Redis budget rebuild on startup.
- Postgres schema & Alembic migration (`0001_initial.py`), transactional settlement, and stale-request crash recovery (`recovery.py`).
- Provider abstraction (`OpenAIAdapter`, `OtherProviderAdapter` translating OpenAI <-> `/v1/messages`, `CircuitBreaker`, `ProviderRouter`).
- Bounded-queue SSE streaming engine with incremental UTF-8 decoding, `tool_calls` delta passthrough, and `asyncio.shield` disconnect draining.
- Configurable dual-format `mock_provider`, 12 integration tests against real Postgres/Redis, `k6` SSE load scripts, and the 10,000-request reconciliation prover (`scripts/reconcile.py`).

---

## 5. Problems Faced & How You Solved Them

### Problem 1: Redis Connection Exhaustion & Latency Under 1,000-Coroutine Bursts
- **Symptom**: Running 1,000 concurrent admissions across 3 limiter instances hit `redis.exceptions.MaxConnectionsError` and `TimeoutError` because `admit.lua` originally issued 122 sequential `GET` calls (`61` RPM + `61` TPM buckets) while coroutines opened too many simultaneous sockets.
- **Solution**:
  1. Replaced the 122 `GET` calls in `admit.lua` with **2 `MGET` calls** (`redis.call('MGET', unpack(rpm_keys))` and `tpm_keys`), cutting Lua execution time dramatically.
  2. Configured bounded connection pooling (`BlockingConnectionPool` in tests, `max_connections=500` in the gateway) so concurrent coroutines multiplex cleanly over healthy connections.

### Problem 2: Mid-Stream Drop Testing with `httpx.ASGITransport`
- **Symptom**: In-process `httpx.ASGITransport` buffered/propagated `ConnectionResetError` from the mock ASGI generator before `anext(stream_iter)` yielded the first chunk, which triggered pre-first-byte fallback instead of testing mid-stream failure.
- **Solution**: Separated the test into (a) an explicit `ProviderCallError` raised *after* `first_chunk` in `stream_response_generator` (verifying `upstream_stream_error` + `[DONE]` emission and settlement) and (b) end-to-end live TCP streaming tests through `nginx` in `scripts/reconcile.py`.

### Problem 3: Non-ASCII Test Headers & Multi-Project Port Collisions
- **Symptom**: Passing `"Hello 🚀 世界!"` in a mock control header raised `UnicodeEncodeError` in `httpx` (HTTP headers are ASCII), and default `5432`/`6379` ports collided with another local Docker stack.
- **Solution**: Tested multi-byte UTF-8 splitting via `X-Mock-Split-Chunks: 1` (since `mock_provider` already emits `" 🚀"` in its default token stream) and parameterized `POSTGRES_HOST_PORT` / `REDIS_HOST_PORT` in `compose.yaml`.

---

## 6. Technical Decisions & Interview Q&A

### Why Redis Lua instead of `MULTI/EXEC` or client-side checks?
- `MULTI/EXEC` cannot read a key, compute a conditional branch (`if rpm + 1 > limit`), and abort atomically without optimistic `WATCH` retries—which thrash under 500–1,000 concurrent requests.
- A Lua script executes **atomically on a single Redis thread**, uses Redis `TIME` (eliminating clock skew across gateway replicas), and reserves RPM, TPM, and budget in one round trip with zero retry loops.

### How does Reserve-and-Settle work, and what if the estimate is wrong?
- At admission, TokenGate reserves `estimated_prompt_tokens + margin + enforced_max_tokens` (and worst-case `reserved_cost_microusd`).
- After the request finishes, `settle.lua` adjusts `{tenant_id}:budget` by `(actual_cost - reserved_cost)` and updates the original second's TPM bucket by `(actual_tokens - reserved_tokens)` (clamped at `0`).
- If the actual usage is lower (common when `max_tokens` isn't reached), the unused budget/TPM is refunded immediately. If higher, the delta is charged.

### What happens if a replica dies between the provider response and Postgres commit?
- Because `insert_pending_request()` writes a `pending` row *before* calling upstream, the request is never invisible.
- On restart, `recovery.py` finds stale `pending` rows, checks if any attempt already wrote to `usage_ledger`, and otherwise inserts an `estimated` row for the reserved amount, marks the request `recovered`, and calls `settle.lua`.
- Meanwhile, the abandoned reservation in Redis remains charged until recovery reconciles it, preventing free usage during crashes.

### Why does fallback stop at the first byte?
- Once HTTP `200` headers and the first SSE chunk are flushed to the client, the HTTP status cannot be changed and splicing tokens from Model B onto Model A's partial output would corrupt semantics, tool-call JSON, and billing attribution.
- Holding response headers until `anext(stream_iter)` succeeds lets TokenGate retry or fall back invisibly before the first byte, and emit a clean SSE error event if a failure occurs mid-stream.

### How are rate limits vs. exhausted budgets vs. Redis outages distinguished?
- **Rate limit (RPM/TPM)**: HTTP `429` (`code: "rate_limit_exceeded"`) with `Retry-After` computed from the oldest active 1-second bucket.
- **Exhausted budget**: HTTP `402 Payment Required` (`code: "budget_exhausted"`) so clients know retrying in 1 second will not help.
- **Redis down / backpressure**: Fail closed with HTTP `503` + `Retry-After`. After Redis data loss, `rebuild_budgets_from_postgres()` reconstructs `{tenant_id}:budget` from `usage_ledger` + `pending` `requests` before admitting traffic.

### What limits exactness?
- `usage_source` is marked `provider` only when upstream returns an explicit `usage` object (via `stream_options: {"include_usage": true}` or non-streaming response).
- If a stream drops mid-flight, a client disconnects before the final usage chunk, or a replica crashes, usage falls back to `estimated` (`tiktoken` / reserved bounds) and is counted separately in `gateway_usage_total{source="estimated"}` and reconciliation reports.
