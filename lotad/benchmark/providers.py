"""Explicit API requests with caching, usage accounting, and no implicit retries."""

from __future__ import annotations

import json
import os
import time
from typing import Any

import httpx
from pydantic import BaseModel, ValidationError

from lotad.benchmark.models import ModelSpec, Usage, digest, strict_schema

ANTHROPIC_URL = "https://api.anthropic.com/v1/messages"
OPENAI_URL = "https://api.openai.com/v1/responses"
ADAPTER_VERSION = "1"


def build_request(
    model: ModelSpec,
    effort: str,
    system: str,
    user: str,
    output: type[BaseModel],
    max_tokens: int,
    cache: bool,
) -> dict[str, Any]:
    if effort not in model.efforts:
        raise ValueError("Effort is not enabled for this model")
    schema = strict_schema(output)
    if model.provider == "anthropic":
        block: dict[str, Any] = {"type": "text", "text": system}
        if cache:
            block["cache_control"] = {"type": "ephemeral"}
        return {
            "model": model.model,
            "max_tokens": max_tokens,
            "thinking": {"type": model.thinking},
            "output_config": {
                "effort": effort,
                "format": {"type": "json_schema", "schema": schema},
            },
            "system": [block],
            "messages": [{"role": "user", "content": user}],
        }
    # On OpenAI low/medium is reasoning. No hidden coercion to 'none'.
    payload: dict[str, Any] = {
        "model": model.model,
        "max_output_tokens": max_tokens,
        "reasoning": {"effort": effort},
        "store": False,
        "input": [
            {"role": "developer", "content": system},
            {"role": "user", "content": user},
        ],
        "text": {
            "format": {
                "type": "json_schema",
                "name": output.__name__,
                "schema": schema,
                "strict": True,
            }
        },
    }
    if cache:
        payload["prompt_cache_key"] = (
            "lotad-bench-" + digest([model.model, effort, system, schema])[:24]
        )
        payload["prompt_cache_options"] = {"mode": "implicit", "ttl": "30m"}
    else:
        payload["prompt_cache_options"] = {"mode": "explicit"}
    return payload


def usage_from_response(provider: str, raw: dict[str, Any]) -> Usage:
    u = raw.get("usage") or {}
    if "input_tokens" not in u or "output_tokens" not in u:
        raise ValueError("Missing usage; billing cannot be established")
    if provider == "anthropic":
        return Usage(
            input_tokens=u.get("input_tokens", 0),
            output_tokens=u.get("output_tokens", 0),
            cache_read_tokens=u.get("cache_read_input_tokens", 0),
            cache_write_tokens=u.get("cache_creation_input_tokens", 0),
        )
    detail = u.get("input_tokens_details") or {}
    cached = detail.get("cached_tokens", 0)
    writes = detail.get("cache_write_tokens", 0)
    if cached + writes > u["input_tokens"]:
        raise ValueError("Inconsistent input usage")
    return Usage(
        input_tokens=max(0, u.get("input_tokens", 0) - cached - writes),
        cache_read_tokens=cached,
        cache_write_tokens=writes,
        output_tokens=u.get("output_tokens", 0),
        reasoning_tokens=(u.get("output_tokens_details") or {}).get("reasoning_tokens", 0),
    )


def parse_response(
    model: ModelSpec, raw: dict[str, Any], output: type[BaseModel]
) -> dict[str, Any]:
    usage = usage_from_response(model.provider, raw)
    if model.provider == "anthropic":
        stop = raw.get("stop_reason")
        text = "".join(b.get("text", "") for b in raw.get("content", []) if b.get("type") == "text")
        truncated = stop == "max_tokens"
        complete = stop == "end_turn"
    else:
        stop = (raw.get("incomplete_details") or {}).get("reason") or raw.get("status")
        text = "".join(
            c.get("text", "")
            for item in raw.get("output", [])
            if item.get("type") == "message"
            for c in item.get("content", [])
            if c.get("type") == "output_text"
        )
        truncated = stop == "max_output_tokens"
        complete = raw.get("status") == "completed"
    result: dict[str, Any] = {
        "status": "truncated" if truncated else "incomplete",
        "stop_reason": stop,
        "usage": usage.model_dump(),
        "cost_usd": usage.cost(model.prices),
        "raw_response": raw,
        "value": None,
    }
    if complete:
        try:
            result["value"] = output.model_validate_json(text).model_dump(mode="json")
            result["status"] = "ok"
        except (ValidationError, ValueError):
            result["status"] = "invalid_output"
    return result


def conservative_cost_bound(payload: dict[str, Any], model: ModelSpec, max_tokens: int) -> float:
    """UTF-8 bytes overestimate text tokens; reserve output and cache-write premium."""
    size = len(json.dumps(payload, ensure_ascii=False).encode()) + 4096
    if size > 100_000:
        raise ValueError("Request exceeds this benchmark's conservative short-context limit")
    return (
        size * max(model.prices.input, model.prices.cache_write) + max_tokens * model.prices.output
    ) / 1_000_000


class Provider:
    def __init__(self, client: httpx.AsyncClient) -> None:
        self.client = client

    @staticmethod
    def check_key(model: ModelSpec) -> str:
        key = "ANTHROPIC_API_KEY" if model.provider == "anthropic" else "OPENAI_API_KEY"
        if not os.environ.get(key):
            raise ValueError(f"Missing {key}; configure it locally, never in a dataset")
        return key

    async def call(
        self, model: ModelSpec, payload: dict[str, Any], output: type[BaseModel]
    ) -> dict[str, Any]:
        key_name = self.check_key(model)
        if model.provider == "anthropic":
            url = ANTHROPIC_URL
            headers = {"x-api-key": os.environ[key_name], "anthropic-version": "2023-06-01"}
        else:
            url = OPENAI_URL
            headers = {"Authorization": "Bearer " + os.environ[key_name]}
        started = time.monotonic()
        try:
            response = await self.client.post(url, json=payload, headers=headers)
        except httpx.RequestError as exc:
            # Do not print request URLs/headers or retry a possibly billed request.
            return {
                "status": "transport_error",
                "error_type": type(exc).__name__,
                "billing_unknown": True,
                "elapsed_seconds": time.monotonic() - started,
            }
        elapsed = time.monotonic() - started
        if response.status_code != 200:
            try:
                error = response.json().get("error", {})
                message = str(error.get("message", ""))[:2000]
            except (ValueError, AttributeError):
                message = "Non-JSON provider error"
            return {
                "status": "http_error",
                "message": message,
                "http_status": response.status_code,
                "request_id": response.headers.get("request-id")
                or response.headers.get("x-request-id"),
                "billing_unknown": response.status_code >= 500,
                "elapsed_seconds": elapsed,
            }
        try:
            result = parse_response(model, response.json(), output)
        except (ValueError, TypeError):
            return {
                "status": "invalid_response",
                "billing_unknown": True,
                "elapsed_seconds": elapsed,
            }
        result.update(elapsed_seconds=elapsed, returned_model=response.json().get("model"))
        return result
