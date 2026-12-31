"""Prompt loading and evidence formatting shared by the benchmark and ingestion."""

from __future__ import annotations

import json
from importlib.resources import files

from lotad.agents.shared_contracts import Candidate, Extraction, Video


def prompt_text(name: str) -> str:
    if name not in {"simplified", "feedback"}:
        raise ValueError("Unknown metadata prompt")
    prompts = files("lotad.agents").joinpath("prompts")
    base = prompts.joinpath(name + ".txt").read_text(encoding="utf-8")
    # Feedback must use the same recording boundaries as extraction, including repairs.
    boundaries = prompts.joinpath("recording_boundaries.txt").read_text(encoding="utf-8")
    return base + "\n" + boundaries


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
