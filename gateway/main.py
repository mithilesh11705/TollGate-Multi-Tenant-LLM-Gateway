from __future__ import annotations

import asyncio
import contextlib
import time
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import asyncpg
import httpx
import redis.asyncio as aioredis
import structlog
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse, StreamingResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import ValidationError

from gateway.accounting import (
    PriceBook,
    estimate_prompt_tokens,
    insert_pending_request,
    settle_request,
)
from gateway.auth import Authenticator
from gateway.config import Settings, get_settings
from gateway.errors import BadRequestError, GatewayError, ServiceUnavailableError
from gateway.limits.limiter import RedisLimiter
from gateway.logging import configure_logging
from gateway.metrics import (
    GATEWAY_INFLIGHT_REQUESTS,
    GATEWAY_OVERHEAD_SECONDS,
    GATEWAY_REJECTIONS_TOTAL,
    GATEWAY_REQUEST_DURATION_SECONDS,
)
from gateway.providers.openai import OpenAIAdapter
from gateway.providers.other import OtherProviderAdapter
from gateway.providers.router import ProviderRouter
from gateway.recovery import recovery_loop
from gateway.schemas import ChatCompletionRequest
from gateway.streaming import stream_response_generator

logger = structlog.get_logger(__name__)


class GatewayState:
    settings: Settings
    pg_pool: asyncpg.Pool
    redis_client: aioredis.Redis
    http_client: httpx.AsyncClient
    authenticator: Authenticator
    limiter: RedisLimiter
    price_book: PriceBook
    router: ProviderRouter
    replica_semaphore: asyncio.Semaphore
    recovery_task: asyncio.Task[None] | None


def create_app(settings_override: Settings | None = None) -> FastAPI:
    state = GatewayState()
    state.settings = settings_override or get_settings()

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        configure_logging()
        s = state.settings
        state.pg_pool = await asyncpg.create_pool(s.postgres_dsn, min_size=5, max_size=50)
        state.redis_client = aioredis.from_url(
            s.redis_url, decode_responses=False, max_connections=500
        )
        state.http_client = httpx.AsyncClient(
            limits=httpx.Limits(
                max_connections=s.httpx_max_connections,
                max_keepalive_connections=s.httpx_max_keepalive,
            ),
            timeout=httpx.Timeout(
                connect=s.httpx_connect_timeout,
                read=s.httpx_read_timeout,
                write=10.0,
                pool=s.httpx_pool_timeout,
            ),
        )
        state.authenticator = Authenticator(
            state.pg_pool, s.api_key_pepper, cache_ttl_seconds=s.auth_cache_ttl_seconds
        )
        state.limiter = RedisLimiter(state.redis_client)
        state.price_book = PriceBook(state.pg_pool)
        await state.price_book.refresh()

        if await state.limiter.check_health():
            await state.limiter.rebuild_budgets_from_postgres(state.pg_pool)

        adapters = [
            OpenAIAdapter(
                name=s.provider_a_name,
                base_url=s.provider_a_url,
                api_key=s.provider_a_api_key,
                client=state.http_client,
            ),
            OtherProviderAdapter(
                name=s.provider_b_name,
                base_url=s.provider_b_url,
                api_key=s.provider_b_api_key,
                client=state.http_client,
            ),
        ]
        state.router = ProviderRouter(
            adapters=adapters,
            max_inflight_per_provider=s.max_inflight_per_provider,
            backpressure_wait_seconds=s.backpressure_wait_seconds,
        )
        state.replica_semaphore = asyncio.Semaphore(s.max_inflight_per_replica)
        state.recovery_task = (
            asyncio.create_task(
                recovery_loop(
                    state.pg_pool,
                    state.limiter,
                    s.recovery_stale_seconds,
                    s.recovery_interval_seconds,
                )
            )
            if s.enable_recovery_loop
            else None
        )
        try:
            yield
        finally:
            if state.recovery_task is not None:
                state.recovery_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await state.recovery_task
            await state.http_client.aclose()
            await state.redis_client.aclose()
            await state.pg_pool.close()

    app = FastAPI(title="TokenGate LLM Gateway", lifespan=lifespan)
    app.state.gw = state

    @app.exception_handler(GatewayError)
    async def gateway_error_handler(_req: Request, exc: GatewayError) -> JSONResponse:
        return exc.to_response()

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/readyz")
    async def readyz() -> Response:
        redis_ok = await state.limiter.check_health()
        if not redis_ok:
            return JSONResponse(status_code=503, content={"status": "redis_unavailable"})
        try:
            await state.pg_pool.fetchval("SELECT 1")
        except Exception:
            return JSONResponse(status_code=503, content={"status": "postgres_unavailable"})
        return JSONResponse(status_code=200, content={"status": "ready"})

    @app.get("/metrics")
    async def metrics() -> Response:
        return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)

    @app.post("/v1/chat/completions")
    async def chat_completions(request: Request) -> Response:
        t_start = time.perf_counter()
        structlog.contextvars.clear_contextvars()

        raw_req_id = request.headers.get("X-Request-ID")
        try:
            request_id = uuid.UUID(raw_req_id) if raw_req_id else uuid.uuid4()
        except ValueError:
            request_id = uuid.uuid4()

        structlog.contextvars.bind_contextvars(request_id=str(request_id))

        # 1. Authenticate (never log Authorization header or prompt bodies)
        try:
            tenant = await state.authenticator.authenticate(request.headers.get("Authorization"))
        except GatewayError as exc:
            GATEWAY_REJECTIONS_TOTAL.labels(reason="auth").inc()
            raise exc

        structlog.contextvars.bind_contextvars(tenant_id=str(tenant.tenant_id))

        # 2. Parse & validate OpenAI-compatible payload
        try:
            raw_body: dict[str, Any] = await request.json()
            req_model = ChatCompletionRequest.model_validate(raw_body)
        except (ValueError, ValidationError) as exc:
            GATEWAY_REJECTIONS_TOTAL.labels(reason="validation").inc()
            raise BadRequestError(f"Invalid request payload: {exc}") from exc

        # 3. Replica-level backpressure
        try:
            await asyncio.wait_for(
                state.replica_semaphore.acquire(),
                timeout=state.settings.backpressure_wait_seconds,
            )
        except TimeoutError as exc:
            GATEWAY_REJECTIONS_TOTAL.labels(reason="backpressure_replica").inc()
            raise ServiceUnavailableError("Gateway replica overloaded.", retry_after=1) from exc

        GATEWAY_INFLIGHT_REQUESTS.labels(scope="replica").inc()
        replica_released = False

        def _release_replica() -> None:
            nonlocal replica_released
            if not replica_released:
                replica_released = True
                GATEWAY_INFLIGHT_REQUESTS.labels(scope="replica").dec()
                state.replica_semaphore.release()

        try:
            # 4. Atomic Redis admission (RPM + TPM + budget)
            messages_dicts = [m.model_dump(exclude_none=True) for m in req_model.messages]
            est_prompt = estimate_prompt_tokens(messages_dicts)
            enforced_max = req_model.effective_max_tokens(state.settings.default_max_tokens)
            reserved_tokens = est_prompt + state.settings.token_safety_margin + enforced_max

            worst_rate = state.price_book.worst_case_rate(
                state.router.provider_names, req_model.model
            )
            reserved_cost = worst_rate.compute_cost(
                est_prompt + state.settings.token_safety_margin, enforced_max
            )

            try:
                await state.limiter.admit(
                    tenant=tenant,
                    request_id=request_id,
                    reserved_tokens=reserved_tokens,
                    reserved_cost_microusd=reserved_cost,
                )
            except GatewayError as exc:
                GATEWAY_REJECTIONS_TOTAL.labels(reason=exc.code or "limiter").inc()
                raise

            # 5. Record pending intent in Postgres before calling upstream
            await insert_pending_request(
                pool=state.pg_pool,
                request_id=request_id,
                tenant_id=tenant.tenant_id,
                reserved_tokens=reserved_tokens,
                reserved_cost_microusd=reserved_cost,
            )

            # Forward only X-Mock-* headers for reproducible test/load knobs
            extra_headers = {
                k: v for k, v in request.headers.items() if k.lower().startswith("x-mock-")
            }
            upstream_payload = req_model.model_dump(exclude_none=True)
            upstream_payload["max_tokens"] = enforced_max

            # 6. Non-streaming vs Streaming
            if not req_model.stream:
                try:
                    provider_name, result, attempts, upstream_wait = await state.router.complete(
                        payload=upstream_payload,
                        request_id=str(request_id),
                        model=req_model.model,
                        price_book=state.price_book,
                        extra_headers=extra_headers,
                    )
                    await asyncio.shield(
                        settle_request(
                            pool=state.pg_pool,
                            limiter=state.limiter,
                            request_id=request_id,
                            tenant_id=tenant.tenant_id,
                            final_status="completed",
                            attempts=attempts,
                        )
                    )
                    total_dur = time.perf_counter() - t_start
                    GATEWAY_REQUEST_DURATION_SECONDS.labels(
                        provider=provider_name, stream="false"
                    ).observe(total_dur)
                    GATEWAY_OVERHEAD_SECONDS.observe(max(0.0, total_dur - upstream_wait))
                    logger.info(
                        "chat_completion_ok",
                        provider=provider_name,
                        stream=False,
                        duration_ms=round(total_dur * 1000, 2),
                    )
                    return JSONResponse(
                        content=result.payload,
                        headers={"X-Request-ID": str(request_id)},
                    )
                except GatewayError:
                    await asyncio.shield(
                        settle_request(
                            pool=state.pg_pool,
                            limiter=state.limiter,
                            request_id=request_id,
                            tenant_id=tenant.tenant_id,
                            final_status="failed",
                            attempts=[],
                        )
                    )
                    raise
                finally:
                    _release_replica()

            # Streaming: hold response headers until first upstream chunk
            try:
                active, prior_attempts = await state.router.open_stream(
                    payload=upstream_payload,
                    request_id=str(request_id),
                    extra_headers=extra_headers,
                )
            except GatewayError:
                await asyncio.shield(
                    settle_request(
                        pool=state.pg_pool,
                        limiter=state.limiter,
                        request_id=request_id,
                        tenant_id=tenant.tenant_id,
                        final_status="failed",
                        attempts=[],
                    )
                )
                _release_replica()
                raise

            client_wants_usage = bool(
                req_model.stream_options and req_model.stream_options.include_usage
            )
            gen = stream_response_generator(
                active=active,
                prior_attempts=prior_attempts,
                request_id=request_id,
                tenant_id=tenant.tenant_id,
                model=req_model.model,
                estimated_prompt_tokens=est_prompt,
                max_tokens=enforced_max,
                client_wants_usage=client_wants_usage,
                pool=state.pg_pool,
                limiter=state.limiter,
                price_book=state.price_book,
                queue_size=state.settings.stream_queue_size,
                client_write_timeout=state.settings.client_write_timeout_seconds,
                request_start_perf=t_start,
                on_done_callback=_release_replica,
            )
            return StreamingResponse(
                gen,
                media_type="text/event-stream",
                headers={
                    "Cache-Control": "no-cache",
                    "X-Accel-Buffering": "no",
                    "X-Request-ID": str(request_id),
                },
            )

        except Exception:
            _release_replica()
            raise

    return app


app = create_app()
