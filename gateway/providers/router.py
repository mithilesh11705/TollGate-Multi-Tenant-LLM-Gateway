from __future__ import annotations

import asyncio
import random
import time
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any

from gateway.accounting import AttemptUsage, PriceBook
from gateway.errors import ServiceUnavailableError, UpstreamError
from gateway.metrics import (
    GATEWAY_FALLBACKS_TOTAL,
    GATEWAY_INFLIGHT_REQUESTS,
    GATEWAY_REJECTIONS_TOTAL,
)
from gateway.providers.base import (
    NormalizedChunk,
    ProviderAdapter,
    ProviderCallError,
    ProviderResult,
)
from gateway.providers.breaker import CircuitBreaker


@dataclass
class ActiveStream:
    provider_name: str
    attempt: int
    first_chunk: NormalizedChunk
    rest_iter: AsyncIterator[NormalizedChunk]
    upstream_wait_seconds: float
    semaphore: asyncio.Semaphore


class ProviderRouter:
    def __init__(
        self,
        adapters: list[ProviderAdapter],
        max_inflight_per_provider: int = 200,
        backpressure_wait_seconds: float = 0.25,
    ) -> None:
        self._adapters = adapters
        self._breakers = {a.name: CircuitBreaker(a.name) for a in adapters}
        self._semaphores = {a.name: asyncio.Semaphore(max_inflight_per_provider) for a in adapters}
        self._wait_seconds = backpressure_wait_seconds

    @property
    def provider_names(self) -> list[str]:
        return [a.name for a in self._adapters]

    async def _acquire_provider(self, name: str) -> asyncio.Semaphore:
        sem = self._semaphores[name]
        try:
            await asyncio.wait_for(sem.acquire(), timeout=self._wait_seconds)
        except TimeoutError as exc:
            GATEWAY_REJECTIONS_TOTAL.labels(reason="backpressure_provider").inc()
            raise ServiceUnavailableError(
                f"Provider {name} capacity saturated.", retry_after=1
            ) from exc
        GATEWAY_INFLIGHT_REQUESTS.labels(scope=f"provider:{name}").inc()
        return sem

    @staticmethod
    def _release_provider(name: str, sem: asyncio.Semaphore) -> None:
        GATEWAY_INFLIGHT_REQUESTS.labels(scope=f"provider:{name}").dec()
        sem.release()

    async def complete(
        self,
        payload: dict[str, Any],
        request_id: str,
        model: str,
        price_book: PriceBook,
        extra_headers: dict[str, str] | None = None,
    ) -> tuple[str, ProviderResult, list[AttemptUsage], float]:
        attempts: list[AttemptUsage] = []
        attempt_num = 0
        last_error: ProviderCallError | None = None
        upstream_wait = 0.0
        prev_provider: str | None = None

        for adapter in self._adapters:
            breaker = self._breakers[adapter.name]
            if not breaker.allow_request():
                if prev_provider is not None:
                    GATEWAY_FALLBACKS_TOTAL.labels(
                        from_provider=prev_provider, to_provider=adapter.name
                    ).inc()
                prev_provider = adapter.name
                continue

            if prev_provider is not None:
                GATEWAY_FALLBACKS_TOTAL.labels(
                    from_provider=prev_provider, to_provider=adapter.name
                ).inc()

            for retry_idx in range(2):
                attempt_num += 1
                sem = await self._acquire_provider(adapter.name)
                t0 = time.perf_counter()
                try:
                    result = await adapter.complete(
                        payload, request_id, attempt_num, extra_headers=extra_headers
                    )
                    upstream_wait += time.perf_counter() - t0
                    breaker.record_success()
                    rate = price_book.get_rate(adapter.name, model)
                    attempts.append(
                        AttemptUsage(
                            attempt=attempt_num,
                            provider=adapter.name,
                            model=model,
                            prompt_tokens=result.prompt_tokens,
                            completion_tokens=result.completion_tokens,
                            cost_microusd=rate.compute_cost(
                                result.prompt_tokens, result.completion_tokens
                            ),
                            price_version=rate.version,
                            usage_source=result.usage_source,
                        )
                    )
                    return adapter.name, result, attempts, upstream_wait
                except ProviderCallError as exc:
                    upstream_wait += time.perf_counter() - t0
                    last_error = exc
                    if exc.retryable:
                        breaker.record_failure()
                    if exc.billable_prompt_tokens > 0 or exc.billable_completion_tokens > 0:
                        rate = price_book.get_rate(adapter.name, model)
                        attempts.append(
                            AttemptUsage(
                                attempt=attempt_num,
                                provider=adapter.name,
                                model=model,
                                prompt_tokens=exc.billable_prompt_tokens,
                                completion_tokens=exc.billable_completion_tokens,
                                cost_microusd=rate.compute_cost(
                                    exc.billable_prompt_tokens, exc.billable_completion_tokens
                                ),
                                price_version=rate.version,
                                usage_source="estimated",
                            )
                        )
                    if not exc.retryable:
                        raise UpstreamError(
                            exc.message, status_code=exc.status_code, code="upstream_bad_request"
                        ) from exc
                    if retry_idx == 0:
                        await asyncio.sleep(random.uniform(0.02, 0.08))
                finally:
                    self._release_provider(adapter.name, sem)

            prev_provider = adapter.name

        if last_error is not None:
            raise UpstreamError(last_error.message, status_code=last_error.status_code)
        raise ServiceUnavailableError("All upstream providers unavailable.", retry_after=2)

    async def open_stream(
        self,
        payload: dict[str, Any],
        request_id: str,
        extra_headers: dict[str, str] | None = None,
    ) -> tuple[ActiveStream, list[AttemptUsage]]:
        """Open upstream stream and pull the first chunk so fallback can happen pre-first-byte."""
        prior_failed_attempts: list[AttemptUsage] = []
        attempt_num = 0
        last_error: ProviderCallError | None = None
        prev_provider: str | None = None

        for adapter in self._adapters:
            breaker = self._breakers[adapter.name]
            if not breaker.allow_request():
                prev_provider = adapter.name
                continue

            if prev_provider is not None:
                GATEWAY_FALLBACKS_TOTAL.labels(
                    from_provider=prev_provider, to_provider=adapter.name
                ).inc()

            for retry_idx in range(2):
                attempt_num += 1
                sem = await self._acquire_provider(adapter.name)
                t0 = time.perf_counter()
                stream_iter = adapter.stream(
                    payload, request_id, attempt_num, extra_headers=extra_headers
                )
                try:
                    first_chunk = await anext(stream_iter)
                    wait_s = time.perf_counter() - t0
                    breaker.record_success()
                    return (
                        ActiveStream(
                            provider_name=adapter.name,
                            attempt=attempt_num,
                            first_chunk=first_chunk,
                            rest_iter=stream_iter,
                            upstream_wait_seconds=wait_s,
                            semaphore=sem,
                        ),
                        prior_failed_attempts,
                    )
                except StopAsyncIteration:
                    self._release_provider(adapter.name, sem)
                    breaker.record_failure()
                    last_error = ProviderCallError(
                        "Upstream closed stream before first byte", 502, True
                    )
                except ProviderCallError as exc:
                    self._release_provider(adapter.name, sem)
                    last_error = exc
                    if exc.retryable:
                        breaker.record_failure()
                    if not exc.retryable:
                        raise UpstreamError(
                            exc.message, status_code=exc.status_code, code="upstream_bad_request"
                        ) from exc
                    if retry_idx == 0:
                        await asyncio.sleep(random.uniform(0.02, 0.08))
                except Exception as exc:
                    self._release_provider(adapter.name, sem)
                    breaker.record_failure()
                    last_error = ProviderCallError(str(exc), 502, True)

            prev_provider = adapter.name

        if last_error is not None:
            raise UpstreamError(last_error.message, status_code=last_error.status_code)
        raise ServiceUnavailableError("All upstream providers unavailable.", retry_after=2)
