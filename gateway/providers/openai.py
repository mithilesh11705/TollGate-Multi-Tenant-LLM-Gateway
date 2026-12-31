from __future__ import annotations

import codecs
import json
from collections.abc import AsyncIterator
from typing import Any

import httpx

from gateway.providers.base import (
    NormalizedChunk,
    ProviderAdapter,
    ProviderCallError,
    ProviderResult,
)


def _is_retryable_status(status_code: int) -> bool:
    return status_code == 429 or status_code >= 500


class OpenAIAdapter(ProviderAdapter):
    def __init__(
        self,
        name: str,
        base_url: str,
        api_key: str,
        client: httpx.AsyncClient,
    ) -> None:
        self.name = name
        self._base_url = base_url.rstrip("/")
        self._api_key = api_key
        self._client = client

    def _headers(
        self, request_id: str, attempt: int, extra_headers: dict[str, str] | None
    ) -> dict[str, str]:
        headers = {
            "Authorization": f"Bearer {self._api_key}",
            "Content-Type": "application/json",
            "X-Request-ID": request_id,
            "X-Attempt": str(attempt),
        }
        if extra_headers:
            headers.update(extra_headers)
        return headers

    async def complete(
        self,
        payload: dict[str, Any],
        request_id: str,
        attempt: int,
        extra_headers: dict[str, str] | None = None,
    ) -> ProviderResult:
        req_body = dict(payload)
        req_body["stream"] = False
        req_body.pop("stream_options", None)

        try:
            resp = await self._client.post(
                f"{self._base_url}/v1/chat/completions",
                json=req_body,
                headers=self._headers(request_id, attempt, extra_headers),
            )
        except httpx.TimeoutException as exc:
            raise ProviderCallError(
                f"Upstream timeout: {exc}", status_code=504, retryable=True
            ) from exc
        except httpx.RequestError as exc:
            raise ProviderCallError(
                f"Upstream connect error: {exc}", status_code=502, retryable=True
            ) from exc

        if resp.status_code >= 400:
            raise ProviderCallError(
                f"Upstream returned {resp.status_code}: {resp.text[:300]}",
                status_code=resp.status_code,
                retryable=_is_retryable_status(resp.status_code),
            )

        data: dict[str, Any] = resp.json()
        usage = data.get("usage")
        if isinstance(usage, dict) and "prompt_tokens" in usage and "completion_tokens" in usage:
            return ProviderResult(
                payload=data,
                prompt_tokens=int(usage["prompt_tokens"]),
                completion_tokens=int(usage["completion_tokens"]),
                usage_source="provider",
            )
        return ProviderResult(
            payload=data,
            prompt_tokens=0,
            completion_tokens=0,
            usage_source="estimated",
        )

    async def stream(
        self,
        payload: dict[str, Any],
        request_id: str,
        attempt: int,
        extra_headers: dict[str, str] | None = None,
    ) -> AsyncIterator[NormalizedChunk]:
        req_body = dict(payload)
        req_body["stream"] = True
        req_body["stream_options"] = {"include_usage": True}

        try:
            async with self._client.stream(
                "POST",
                f"{self._base_url}/v1/chat/completions",
                json=req_body,
                headers=self._headers(request_id, attempt, extra_headers),
            ) as resp:
                if resp.status_code >= 400:
                    body_bytes = await resp.aread()
                    body_preview = body_bytes.decode("utf-8", "replace")[:300]
                    raise ProviderCallError(
                        f"Upstream returned {resp.status_code}: {body_preview}",
                        status_code=resp.status_code,
                        retryable=_is_retryable_status(resp.status_code),
                    )

                decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
                buffer = ""

                async for raw_bytes in resp.aiter_bytes():
                    buffer += decoder.decode(raw_bytes, final=False)
                    while "\n\n" in buffer:
                        frame, buffer = buffer.split("\n\n", 1)
                        chunk = self._parse_sse_frame(frame)
                        if chunk is not None:
                            yield chunk

                tail = decoder.decode(b"", final=True)
                if tail:
                    buffer += tail
                if buffer.strip():
                    chunk = self._parse_sse_frame(buffer)
                    if chunk is not None:
                        yield chunk

        except httpx.TimeoutException as exc:
            raise ProviderCallError(
                f"Upstream stream timeout: {exc}", status_code=504, retryable=True
            ) from exc
        except httpx.RequestError as exc:
            raise ProviderCallError(
                f"Upstream stream error: {exc}", status_code=502, retryable=True
            ) from exc

    @staticmethod
    def _parse_sse_frame(frame: str) -> NormalizedChunk | None:
        data_lines: list[str] = []
        for line in frame.splitlines():
            if line.startswith("data:"):
                data_lines.append(line[5:].lstrip(" "))
        if not data_lines:
            return None

        data_str = "\n".join(data_lines).strip()
        if data_str == "[DONE]":
            return NormalizedChunk(raw_sse_bytes=b"data: [DONE]\n\n", is_done=True)

        sse_bytes = f"data: {data_str}\n\n".encode()
        try:
            obj = json.loads(data_str)
        except json.JSONDecodeError:
            return NormalizedChunk(raw_sse_bytes=sse_bytes)

        usage = obj.get("usage")
        choices = obj.get("choices") or []
        is_usage_only = isinstance(usage, dict) and len(choices) == 0

        text_delta = ""
        is_content = False
        if choices:
            delta = choices[0].get("delta") or {}
            content = delta.get("content")
            if isinstance(content, str) and content:
                text_delta = content
                is_content = True
            elif delta.get("tool_calls"):
                is_content = True

        p_tok = (
            int(usage["prompt_tokens"])
            if isinstance(usage, dict) and "prompt_tokens" in usage
            else None
        )
        c_tok = (
            int(usage["completion_tokens"])
            if isinstance(usage, dict) and "completion_tokens" in usage
            else None
        )
        return NormalizedChunk(
            raw_sse_bytes=sse_bytes,
            is_content=is_content,
            is_usage_only=is_usage_only,
            prompt_tokens=p_tok,
            completion_tokens=c_tok,
            text_delta=text_delta,
        )
