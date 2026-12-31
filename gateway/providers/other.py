from __future__ import annotations

import codecs
import json
import time
import uuid
from collections.abc import AsyncIterator
from typing import Any

import httpx

from gateway.providers.base import (
    NormalizedChunk,
    ProviderAdapter,
    ProviderCallError,
    ProviderResult,
)


def _to_other_payload(openai_payload: dict[str, Any], stream: bool) -> dict[str, Any]:
    out: dict[str, Any] = {
        "model": openai_payload.get("model", "claude-3-5-haiku"),
        "messages": openai_payload.get("messages", []),
        "max_tokens": openai_payload.get("max_tokens")
        or openai_payload.get("max_completion_tokens")
        or 1024,
        "stream": stream,
    }
    if "temperature" in openai_payload and openai_payload["temperature"] is not None:
        out["temperature"] = openai_payload["temperature"]
    return out


class OtherProviderAdapter(ProviderAdapter):
    """Translates OpenAI chat completions to/from an Anthropic-style /v1/messages provider."""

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
            "x-api-key": self._api_key,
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
        req_body = _to_other_payload(payload, stream=False)
        try:
            resp = await self._client.post(
                f"{self._base_url}/v1/messages",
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
                f"Upstream returned {resp.status_code}",
                status_code=resp.status_code,
                retryable=resp.status_code == 429 or resp.status_code >= 500,
            )

        data: dict[str, Any] = resp.json()
        text_parts = [
            block.get("text", "")
            for block in data.get("content", [])
            if isinstance(block, dict) and block.get("type") == "text"
        ]
        usage = data.get("usage") or {}
        prompt_tokens = int(usage.get("input_tokens", 0))
        completion_tokens = int(usage.get("output_tokens", 0))

        openai_resp = {
            "id": f"chatcmpl-{data.get('id', uuid.uuid4().hex[:12])}",
            "object": "chat.completion",
            "created": int(time.time()),
            "model": data.get("model", payload.get("model", "unknown")),
            "choices": [
                {
                    "index": 0,
                    "message": {"role": "assistant", "content": "".join(text_parts)},
                    "finish_reason": "stop",
                }
            ],
            "usage": {
                "prompt_tokens": prompt_tokens,
                "completion_tokens": completion_tokens,
                "total_tokens": prompt_tokens + completion_tokens,
            },
        }
        return ProviderResult(
            payload=openai_resp,
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
            usage_source="provider" if usage else "estimated",
        )

    async def stream(
        self,
        payload: dict[str, Any],
        request_id: str,
        attempt: int,
        extra_headers: dict[str, str] | None = None,
    ) -> AsyncIterator[NormalizedChunk]:
        req_body = _to_other_payload(payload, stream=True)
        cid = f"chatcmpl-{uuid.uuid4().hex[:16]}"
        created = int(time.time())
        model = str(payload.get("model", "claude-3-5-haiku"))
        input_tokens = 0

        try:
            async with self._client.stream(
                "POST",
                f"{self._base_url}/v1/messages",
                json=req_body,
                headers=self._headers(request_id, attempt, extra_headers),
            ) as resp:
                if resp.status_code >= 400:
                    await resp.aread()
                    raise ProviderCallError(
                        f"Upstream returned {resp.status_code}",
                        status_code=resp.status_code,
                        retryable=resp.status_code == 429 or resp.status_code >= 500,
                    )

                decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
                buffer = ""

                async for raw_bytes in resp.aiter_bytes():
                    buffer += decoder.decode(raw_bytes, final=False)
                    while "\n\n" in buffer:
                        frame, buffer = buffer.split("\n\n", 1)
                        chunk, input_tokens = self._translate_frame(
                            frame, cid, created, model, input_tokens
                        )
                        if chunk is not None:
                            yield chunk

                tail = decoder.decode(b"", final=True)
                if tail:
                    buffer += tail
                if buffer.strip():
                    chunk, input_tokens = self._translate_frame(
                        buffer, cid, created, model, input_tokens
                    )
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
    def _translate_frame(
        frame: str,
        cid: str,
        created: int,
        model: str,
        input_tokens: int,
    ) -> tuple[NormalizedChunk | None, int]:
        data_lines = [
            line[5:].lstrip(" ") for line in frame.splitlines() if line.startswith("data:")
        ]
        if not data_lines:
            return None, input_tokens

        try:
            ev = json.loads("\n".join(data_lines))
        except json.JSONDecodeError:
            return None, input_tokens

        ev_type = ev.get("type")
        if ev_type == "message_start":
            msg = ev.get("message") or {}
            usage = msg.get("usage") or {}
            input_tokens = int(usage.get("input_tokens", 0))
            chunk_obj = {
                "id": cid,
                "object": "chat.completion.chunk",
                "created": created,
                "model": model,
                "choices": [{"index": 0, "delta": {"role": "assistant"}, "finish_reason": None}],
            }
            return NormalizedChunk(
                raw_sse_bytes=f"data: {json.dumps(chunk_obj)}\n\n".encode(),
                is_content=False,
            ), input_tokens

        if ev_type == "content_block_delta":
            text = (ev.get("delta") or {}).get("text", "")
            chunk_obj = {
                "id": cid,
                "object": "chat.completion.chunk",
                "created": created,
                "model": model,
                "choices": [{"index": 0, "delta": {"content": text}, "finish_reason": None}],
            }
            return NormalizedChunk(
                raw_sse_bytes=f"data: {json.dumps(chunk_obj, ensure_ascii=False)}\n\n".encode(),
                is_content=bool(text),
                text_delta=text,
            ), input_tokens

        if ev_type == "message_delta":
            output_tokens = int((ev.get("usage") or {}).get("output_tokens", 0))
            usage_obj = {
                "id": cid,
                "object": "chat.completion.chunk",
                "created": created,
                "model": model,
                "choices": [],
                "usage": {
                    "prompt_tokens": input_tokens,
                    "completion_tokens": output_tokens,
                    "total_tokens": input_tokens + output_tokens,
                },
            }
            return NormalizedChunk(
                raw_sse_bytes=f"data: {json.dumps(usage_obj)}\n\n".encode(),
                is_usage_only=True,
                prompt_tokens=input_tokens,
                completion_tokens=output_tokens,
            ), input_tokens

        if ev_type == "message_stop":
            return NormalizedChunk(raw_sse_bytes=b"data: [DONE]\n\n", is_done=True), input_tokens

        return None, input_tokens
