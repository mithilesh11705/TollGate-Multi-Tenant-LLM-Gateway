from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class NormalizedChunk:
    """Single normalized SSE event in OpenAI chat.completion.chunk format."""

    raw_sse_bytes: bytes
    is_content: bool = False
    is_usage_only: bool = False
    is_done: bool = False
    prompt_tokens: int | None = None
    completion_tokens: int | None = None
    text_delta: str = ""


@dataclass(frozen=True)
class ProviderResult:
    payload: dict[str, Any]
    prompt_tokens: int
    completion_tokens: int
    usage_source: str  # 'provider' | 'estimated'


class ProviderCallError(Exception):
    def __init__(
        self,
        message: str,
        status_code: int = 502,
        retryable: bool = False,
        billable_prompt_tokens: int = 0,
        billable_completion_tokens: int = 0,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code
        self.retryable = retryable
        self.billable_prompt_tokens = billable_prompt_tokens
        self.billable_completion_tokens = billable_completion_tokens


class ProviderAdapter(ABC):
    name: str

    @abstractmethod
    async def complete(
        self,
        payload: dict[str, Any],
        request_id: str,
        attempt: int,
        extra_headers: dict[str, str] | None = None,
    ) -> ProviderResult:
        ...

    @abstractmethod
    def stream(
        self,
        payload: dict[str, Any],
        request_id: str,
        attempt: int,
        extra_headers: dict[str, str] | None = None,
    ) -> AsyncIterator[NormalizedChunk]:
        ...
