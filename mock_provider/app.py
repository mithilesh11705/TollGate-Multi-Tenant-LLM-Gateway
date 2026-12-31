from __future__ import annotations

import asyncio
import json
import os
import random
import time
import uuid
from collections.abc import AsyncIterator
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse, StreamingResponse

app = FastAPI(title="TokenGate Mock Provider")


@dataclass
class MockConfig:
    first_token_delay_ms: int = int(os.getenv("MOCK_FIRST_TOKEN_DELAY_MS", "20"))
    tokens_per_sec: float = float(os.getenv("MOCK_TOKENS_PER_SEC", "100"))
    error_rate: float = float(os.getenv("MOCK_ERROR_RATE", "0.0"))
    drop_mid_stream_rate: float = float(os.getenv("MOCK_DROP_MID_STREAM_RATE", "0.0"))
    usage_log_path: str = os.getenv("MOCK_USAGE_LOG_PATH", "")


CONFIG = MockConfig()
USAGE_RECORDS: list[dict[str, Any]] = []


def _record_usage(
    request_id: str,
    attempt: int,
    endpoint: str,
    model: str,
    prompt_tokens: int,
    completion_tokens: int,
    status: str,
) -> None:
    entry = {
        "request_id": request_id,
        "attempt": attempt,
        "endpoint": endpoint,
        "model": model,
        "prompt_tokens": prompt_tokens,
        "completion_tokens": completion_tokens,
        "status": status,
        "ts": time.time(),
    }
    USAGE_RECORDS.append(entry)
    if CONFIG.usage_log_path:
        path = Path(CONFIG.usage_log_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(entry) + "\n")


def _estimate_prompt_tokens(messages: list[dict[str, Any]]) -> int:
    total = 0
    for m in messages:
        content = m.get("content") or ""
        if isinstance(content, str):
            total += max(1, len(content.split()))
        elif isinstance(content, list):
            total += max(1, sum(len(str(p).split()) for p in content))
        else:
            total += 4
    return max(4, total + 3)


def _header_int(request: Request, name: str, default: int) -> int:
    val = request.headers.get(name)
    return int(val) if val is not None else default


def _header_float(request: Request, name: str, default: float) -> float:
    val = request.headers.get(name)
    return float(val) if val is not None else default


def _maybe_error(request: Request) -> JSONResponse | None:
    forced_status = request.headers.get("X-Mock-Error-Status")
    if forced_status:
        code = int(forced_status)
        return JSONResponse(
            status_code=code,
            content={"error": {"message": f"Mock forced error {code}", "type": "mock_error"}},
        )
    err_rate = _header_float(request, "X-Mock-Error-Rate", CONFIG.error_rate)
    if err_rate > 0 and random.random() < err_rate:
        return JSONResponse(
            status_code=503,
            content={"error": {"message": "Mock transient upstream error", "type": "server_error"}},
        )
    return None


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/admin/config")
async def update_config(payload: dict[str, Any]) -> dict[str, Any]:
    if "first_token_delay_ms" in payload:
        CONFIG.first_token_delay_ms = int(payload["first_token_delay_ms"])
    if "tokens_per_sec" in payload:
        CONFIG.tokens_per_sec = float(payload["tokens_per_sec"])
    if "error_rate" in payload:
        CONFIG.error_rate = float(payload["error_rate"])
    if "drop_mid_stream_rate" in payload:
        CONFIG.drop_mid_stream_rate = float(payload["drop_mid_stream_rate"])
    return asdict(CONFIG)


@app.get("/admin/usage")
async def get_usage() -> dict[str, Any]:
    return {"records": USAGE_RECORDS}


def _clear_usage_file() -> None:
    if CONFIG.usage_log_path and Path(CONFIG.usage_log_path).exists():
        Path(CONFIG.usage_log_path).unlink()


@app.delete("/admin/usage")
async def clear_usage() -> dict[str, str]:
    USAGE_RECORDS.clear()
    await asyncio.to_thread(_clear_usage_file)
    return {"status": "cleared"}


@app.post("/v1/chat/completions")
async def chat_completions(request: Request) -> Response:
    body: dict[str, Any] = await request.json()
    request_id = request.headers.get("X-Request-ID") or str(uuid.uuid4())
    attempt = _header_int(request, "X-Attempt", 1)

    err = _maybe_error(request)
    if err is not None:
        return err

    model = str(body.get("model", "gpt-4o-mini"))
    messages: list[dict[str, Any]] = body.get("messages", [])
    stream = bool(body.get("stream", False))
    include_usage = bool((body.get("stream_options") or {}).get("include_usage", False))
    max_tokens = int(body.get("max_tokens") or 16)
    tools = body.get("tools")

    prompt_tokens = _estimate_prompt_tokens(messages)
    delay_ms = _header_int(request, "X-Mock-First-Token-Delay-Ms", CONFIG.first_token_delay_ms)
    tps = _header_float(request, "X-Mock-Tokens-Per-Sec", CONFIG.tokens_per_sec)
    drop_rate = _header_float(request, "X-Mock-Drop-Mid-Stream", CONFIG.drop_mid_stream_rate)
    custom_text = request.headers.get("X-Mock-Response-Text")

    if custom_text is not None:
        tokens = [custom_text[i : i + 2] for i in range(0, len(custom_text), 2)] or ["ok"]
    else:
        sample = ["Hello", " from", " TokenGate", " mock", " provider", "!", " 🚀", " Done."]
        tokens = [sample[i % len(sample)] for i in range(min(max_tokens, 16))]

    completion_tokens = len(tokens)

    if not stream:
        if delay_ms > 0:
            await asyncio.sleep(delay_ms / 1000.0)
        _record_usage(
            request_id, attempt, "openai", model, prompt_tokens, completion_tokens, "completed"
        )
        message_obj: dict[str, Any] = {"role": "assistant", "content": "".join(tokens)}
        if tools:
            first_tool = tools[0]["function"]["name"]
            message_obj = {
                "role": "assistant",
                "content": None,
                "tool_calls": [
                    {
                        "id": f"call_{uuid.uuid4().hex[:12]}",
                        "type": "function",
                        "function": {"name": first_tool, "arguments": '{"ok": true}'},
                    }
                ],
            }
        return JSONResponse(
            {
                "id": f"chatcmpl-{uuid.uuid4().hex[:16]}",
                "object": "chat.completion",
                "created": int(time.time()),
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "message": message_obj,
                        "finish_reason": "tool_calls" if tools else "stop",
                    }
                ],
                "usage": {
                    "prompt_tokens": prompt_tokens,
                    "completion_tokens": completion_tokens,
                    "total_tokens": prompt_tokens + completion_tokens,
                },
            }
        )

    async def sse_gen() -> AsyncIterator[bytes]:
        if delay_ms > 0:
            await asyncio.sleep(delay_ms / 1000.0)

        cid = f"chatcmpl-{uuid.uuid4().hex[:16]}"
        created = int(time.time())
        interval = 1.0 / tps if tps > 0 else 0.0
        drop_after = (
            max(1, len(tokens) // 2) if (drop_rate > 0 and random.random() < drop_rate) else None
        )

        emitted = 0
        try:
            for idx, tok in enumerate(tokens):
                if drop_after is not None and idx >= drop_after:
                    _record_usage(
                        request_id, attempt, "openai", model, prompt_tokens, emitted, "dropped"
                    )
                    raise ConnectionResetError("Simulated mid-stream drop")

                delta: dict[str, Any] = {"role": "assistant"} if idx == 0 else {}
                if tools and idx == 0:
                    first_tool = tools[0]["function"]["name"]
                    delta["tool_calls"] = [
                        {
                            "index": 0,
                            "id": f"call_{uuid.uuid4().hex[:12]}",
                            "type": "function",
                            "function": {"name": first_tool, "arguments": '{"ok":'},
                        }
                    ]
                elif tools and idx == 1:
                    delta["tool_calls"] = [
                        {"index": 0, "function": {"arguments": " true}"}}
                    ]
                elif not tools:
                    delta["content"] = tok

                chunk = {
                    "id": cid,
                    "object": "chat.completion.chunk",
                    "created": created,
                    "model": model,
                    "choices": [{"index": 0, "delta": delta, "finish_reason": None}],
                }
                line = f"data: {json.dumps(chunk, ensure_ascii=False)}\n\n".encode()
                # Optionally split a multi-byte UTF-8 frame across chunks to test parser buffering
                if request.headers.get("X-Mock-Split-Chunks") == "1" and len(line) > 10:
                    mid = len(line) // 2
                    yield line[:mid]
                    yield line[mid:]
                else:
                    yield line
                emitted += 1
                if interval > 0:
                    await asyncio.sleep(interval)

            finish_chunk = {
                "id": cid,
                "object": "chat.completion.chunk",
                "created": created,
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "delta": {},
                        "finish_reason": "tool_calls" if tools else "stop",
                    }
                ],
            }
            yield f"data: {json.dumps(finish_chunk)}\n\n".encode()

            if include_usage:
                usage_chunk = {
                    "id": cid,
                    "object": "chat.completion.chunk",
                    "created": created,
                    "model": model,
                    "choices": [],
                    "usage": {
                        "prompt_tokens": prompt_tokens,
                        "completion_tokens": emitted,
                        "total_tokens": prompt_tokens + emitted,
                    },
                }
                yield f"data: {json.dumps(usage_chunk)}\n\n".encode()

            _record_usage(
                request_id, attempt, "openai", model, prompt_tokens, emitted, "completed"
            )
            yield b"data: [DONE]\n\n"
        except asyncio.CancelledError:
            _record_usage(
                request_id, attempt, "openai", model, prompt_tokens, emitted, "cancelled"
            )
            raise

    return StreamingResponse(sse_gen(), media_type="text/event-stream")


@app.post("/v1/messages")
async def anthropic_style_messages(request: Request) -> Response:
    """Alternate provider format (Anthropic-style) for Provider B adapter translation."""
    body: dict[str, Any] = await request.json()
    request_id = request.headers.get("X-Request-ID") or str(uuid.uuid4())
    attempt = _header_int(request, "X-Attempt", 1)

    err = _maybe_error(request)
    if err is not None:
        return err

    model = str(body.get("model", "claude-3-5-haiku"))
    messages: list[dict[str, Any]] = body.get("messages", [])
    stream = bool(body.get("stream", False))
    max_tokens = int(body.get("max_tokens") or 16)
    prompt_tokens = _estimate_prompt_tokens(messages)
    delay_ms = _header_int(request, "X-Mock-First-Token-Delay-Ms", CONFIG.first_token_delay_ms)
    tps = _header_float(request, "X-Mock-Tokens-Per-Sec", CONFIG.tokens_per_sec)

    sample = ["Fallback", " from", " Provider", " B", "!"]
    tokens = [sample[i % len(sample)] for i in range(min(max_tokens, 8))]
    completion_tokens = len(tokens)

    if not stream:
        if delay_ms > 0:
            await asyncio.sleep(delay_ms / 1000.0)
        _record_usage(
            request_id, attempt, "other", model, prompt_tokens, completion_tokens, "completed"
        )
        return JSONResponse(
            {
                "id": f"msg_{uuid.uuid4().hex[:16]}",
                "type": "message",
                "role": "assistant",
                "model": model,
                "content": [{"type": "text", "text": "".join(tokens)}],
                "stop_reason": "end_turn",
                "usage": {
                    "input_tokens": prompt_tokens,
                    "output_tokens": completion_tokens,
                },
            }
        )

    async def sse_gen() -> AsyncIterator[bytes]:
        if delay_ms > 0:
            await asyncio.sleep(delay_ms / 1000.0)

        msg_id = f"msg_{uuid.uuid4().hex[:16]}"
        start_ev = {
            "type": "message_start",
            "message": {
                "id": msg_id,
                "model": model,
                "usage": {"input_tokens": prompt_tokens, "output_tokens": 0},
            },
        }
        yield f"event: message_start\ndata: {json.dumps(start_ev)}\n\n".encode()

        interval = 1.0 / tps if tps > 0 else 0.0
        emitted = 0
        for tok in tokens:
            delta_ev = {
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "text_delta", "text": tok},
            }
            yield f"event: content_block_delta\ndata: {json.dumps(delta_ev)}\n\n".encode()
            emitted += 1
            if interval > 0:
                await asyncio.sleep(interval)

        stop_ev = {
            "type": "message_delta",
            "delta": {"stop_reason": "end_turn"},
            "usage": {"output_tokens": emitted},
        }
        yield f"event: message_delta\ndata: {json.dumps(stop_ev)}\n\n".encode()
        yield b'event: message_stop\ndata: {"type": "message_stop"}\n\n'
        _record_usage(request_id, attempt, "other", model, prompt_tokens, emitted, "completed")

    return StreamingResponse(sse_gen(), media_type="text/event-stream")
