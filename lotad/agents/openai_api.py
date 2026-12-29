"""OpenAI Responses request construction shared by production and benchmarking."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel

from lotad.agents.shared_contracts import digest, strict_schema


def build_openai_request(
    model: str,
    effort: str,
    system: str,
    user: str,
    output: type[BaseModel],
    max_tokens: int,
    cache: bool,
) -> dict[str, Any]:
    schema = strict_schema(output)
    # On OpenAI low/medium is reasoning. No hidden coercion to 'none'.
    payload: dict[str, Any] = {
        "model": model,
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
        payload["prompt_cache_key"] = "lotad-bench-" + digest([model, effort, system, schema])[:24]
        payload["prompt_cache_options"] = {"mode": "implicit", "ttl": "30m"}
    else:
        payload["prompt_cache_options"] = {"mode": "explicit"}
    return payload
