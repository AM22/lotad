"""Prompt loading and evidence formatting shared by the benchmark and ingestion."""

from __future__ import annotations

import json
from importlib.resources import files

from lotad.agents.shared_contracts import Candidate, ExtractionFields, Video


def prompt_text(name: str) -> str:
    if name not in {"simplified", "feedback"}:
        raise ValueError("Unknown metadata prompt")
    return files("lotad.agents").joinpath("prompts", name + ".txt").read_text(encoding="utf-8")


def ingestion_prompt_text(name: str) -> str:
    """Use the clearer production label while keeping benchmark control text frozen."""
    return prompt_text(name).replace("preview", "excerpt") + (
        "\nA promotional music video (PV) containing one complete recording is single_song, "
        "not an excerpt. Excerpt covers XFDs/crossfades and other clips of recordings. "
        "Promotion alone does not establish that content is excerpted.\n"
    )


def feedback_input(video: Video, extraction: ExtractionFields, candidates: list[Candidate]) -> str:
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
