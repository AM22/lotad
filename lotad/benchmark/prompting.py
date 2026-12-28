"""Keep source evidence, labels, and historical predictions strictly separated."""

from __future__ import annotations

import json
from importlib.resources import files

from lotad.benchmark.models import Candidate, Case, Extraction, candidate_key


def prompt_text(name: str) -> str:
    if name not in {"legacy_corrected", "simplified", "feedback"}:
        raise ValueError(f"Unknown prompt: {name}")
    return files("lotad.benchmark").joinpath("prompts", name + ".txt").read_text()


def extraction_input(case: Case) -> str:
    return json.dumps(case.video.model_dump(mode="json"), ensure_ascii=False)


def candidate_input(candidate: Candidate) -> dict:
    return {"key": candidate_key(candidate), **candidate.model_dump(mode="json")}


def feedback_input(case: Case, extraction: Extraction) -> str:
    return json.dumps(
        {
            "video": case.video.model_dump(mode="json"),
            "extraction": extraction.model_dump(mode="json"),
            "candidates": [candidate_input(c) for c in case.candidates],
        },
        ensure_ascii=False,
    )
