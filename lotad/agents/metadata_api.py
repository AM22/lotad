"""OpenAI request construction shared with the measured benchmark variant."""

from __future__ import annotations

import json
from importlib.resources import files
from typing import Any

from pydantic import BaseModel

from lotad.agents.metadata_contracts import Candidate, Extraction, Video, digest, strict_schema


def prompt_text(name: str) -> str:
    if name not in {"simplified", "feedback"}:
        raise ValueError("Unknown metadata prompt")
    return files("lotad.agents").joinpath("prompts", name + ".txt").read_text(encoding="utf-8")


def feedback_input(video: Video, extraction: Extraction, candidates: list[Candidate]) -> str:
    return json.dumps(
        {
            "video": video.model_dump(mode="json"),
            "extraction": extraction.model_dump(mode="json"),
            "candidates": [
                {"key": f"{c.entity_type}:{c.id}", **c.model_dump(mode="json")} for c in candidates
            ],
        },
        ensure_ascii=False,
    )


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
