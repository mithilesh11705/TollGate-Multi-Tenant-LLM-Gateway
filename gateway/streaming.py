from __future__ import annotations

import asyncio
import json
import time
import uuid
from collections.abc import AsyncIterator, Callable

import asyncpg
import structlog

from gateway.accounting import (
    AttemptUsage,
    PriceBook,
    estimate_text_tokens,
    settle_request,
)
from gateway.errors import openai_error_payload
from gateway.limits.limiter import RedisLimiter
from gateway.metrics import (
    GATEWAY_INFLIGHT_REQUESTS,
    GATEWAY_OVERHEAD_SECONDS,
    GATEWAY_REQUEST_DURATION_SECONDS,
    GATEWAY_TTFT_SECONDS,
)
from gateway.providers.base import NormalizedChunk, ProviderCallError
from gateway.providers.router import ActiveStream

logger = structlog.get_logger(__name__)

_SENTINEL = object()


async def stream_response_generator(
    active: ActiveStream,
    prior_attempts: list[AttemptUsage],
    request_id: uuid.UUID,
    tenant_id: uuid.UUID,
    model: str,
    estimated_prompt_tokens: int,
    max_tokens: int,
    client_wants_usage: bool,
    pool: asyncpg.Pool,
    limiter: RedisLimiter,
    price_book: PriceBook,
    queue_size: int,
    client_write_timeout: float,
    request_start_perf: float,
    on_done_callback: Callable[[], None],
) -> AsyncIterator[bytes]:
    queue: asyncio.Queue[bytes | object] = asyncio.Queue(maxsize=queue_size)
    client_connected = True

    async def _produce() -> None:
        nonlocal client_connected
        provider_prompt_tokens: int | None = None
        provider_completion_tokens: int | None = None
        accumulated_text: list[str] = []
        chunk_count = 0
        ttft_recorded = False
        final_status = "completed"
        upstream_wait = active.upstream_wait_seconds

        async def _enqueue(data: bytes) -> None:
            nonlocal client_connected
            if not client_connected:
                return
            try:
                await asyncio.wait_for(queue.put(data), timeout=client_write_timeout)
            except TimeoutError:
                client_connected = False
                logger.warning(
                    "client_write_timeout_draining",
                    request_id=str(request_id),
                    tenant_id=str(tenant_id),
                )

        def _handle_chunk(chunk: NormalizedChunk) -> bool:
            nonlocal provider_prompt_tokens, provider_completion_tokens, ttft_recorded, chunk_count
            if chunk.is_content and not ttft_recorded:
                ttft_recorded = True
                GATEWAY_TTFT_SECONDS.labels(provider=active.provider_name).observe(
                    time.perf_counter() - request_start_perf
                )
            if chunk.text_delta:
                accumulated_text.append(chunk.text_delta)
            if chunk.is_content:
                chunk_count += 1
            if chunk.prompt_tokens is not None:
                provider_prompt_tokens = chunk.prompt_tokens
            if chunk.completion_tokens is not None:
                provider_completion_tokens = chunk.completion_tokens

            return not (chunk.is_usage_only and not client_wants_usage)

        try:
            if _handle_chunk(active.first_chunk):
                await _enqueue(active.first_chunk.raw_sse_bytes)

            while True:
                t_wait = time.perf_counter()
                try:
                    chunk = await anext(active.rest_iter)
                except StopAsyncIteration:
                    break
                upstream_wait += time.perf_counter() - t_wait

                if _handle_chunk(chunk):
                    await _enqueue(chunk.raw_sse_bytes)

                # Bound draining on client disconnect by max_tokens
                if not client_connected and chunk_count >= max_tokens:
                    break

        except ProviderCallError as exc:
            final_status = "failed"
            err_payload = openai_error_payload(exc.message, code="upstream_stream_error")
            await _enqueue(f"data: {json.dumps(err_payload)}\n\n".encode())
            await _enqueue(b"data: [DONE]\n\n")
        except Exception as exc:
            final_status = "failed"
            err_payload = openai_error_payload(str(exc), code="internal_stream_error")
            await _enqueue(f"data: {json.dumps(err_payload)}\n\n".encode())
            await _enqueue(b"data: [DONE]\n\n")
        finally:
            GATEWAY_INFLIGHT_REQUESTS.labels(scope=f"provider:{active.provider_name}").dec()
            active.semaphore.release()

            if provider_prompt_tokens is not None and provider_completion_tokens is not None:
                p_tok = provider_prompt_tokens
                c_tok = provider_completion_tokens
                usage_source = "provider"
            else:
                p_tok = estimated_prompt_tokens
                c_tok = max(chunk_count, estimate_text_tokens("".join(accumulated_text)))
                usage_source = "estimated"

            rate = price_book.get_rate(active.provider_name, model)
            attempts = [
                *prior_attempts,
                AttemptUsage(
                    attempt=active.attempt,
                    provider=active.provider_name,
                    model=model,
                    prompt_tokens=p_tok,
                    completion_tokens=c_tok,
                    cost_microusd=rate.compute_cost(p_tok, c_tok),
                    price_version=rate.version,
                    usage_source=usage_source,
                ),
            ]
            try:
                await asyncio.shield(
                    settle_request(
                        pool=pool,
                        limiter=limiter,
                        request_id=request_id,
                        tenant_id=tenant_id,
                        final_status=final_status,
                        attempts=attempts,
                    )
                )
            except Exception as settle_exc:
                logger.error(
                    "stream_settlement_failed",
                    request_id=str(request_id),
                    error=str(settle_exc),
                )

            total_dur = time.perf_counter() - request_start_perf
            GATEWAY_REQUEST_DURATION_SECONDS.labels(
                provider=active.provider_name, stream="true"
            ).observe(total_dur)
            GATEWAY_OVERHEAD_SECONDS.observe(max(0.0, total_dur - upstream_wait))
            on_done_callback()
            await queue.put(_SENTINEL)

    producer_task = asyncio.create_task(_produce())

    try:
        while True:
            item = await queue.get()
            if item is _SENTINEL:
                break
            assert isinstance(item, bytes)
            yield item
    except (asyncio.CancelledError, GeneratorExit):
        # Client disconnected: keep producer draining upstream up to max_tokens & settling!
        client_connected = False
        raise
    finally:
        if not producer_task.done():
            client_connected = False
