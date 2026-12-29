"""Keep source evidence, labels, and historical predictions strictly separated."""

from __future__ import annotations

import json
from importlib.resources import files

from lotad.benchmark.models import Candidate, Case, Extraction, candidate_key

EXTRACTION_PROMPTS = {"legacy_corrected", "simplified", "simplified_old", "simplified_v2"}
FEEDBACK_ADDENDA = {
    "simplified": "simplified_feedback",
    "simplified_v2": "simplified_v2_feedback",
}


def prompt_text(name: str) -> str:
    if name not in {*EXTRACTION_PROMPTS, "feedback", *FEEDBACK_ADDENDA.values()}:
        raise ValueError(f"Unknown prompt: {name}")
    return files("lotad.benchmark").joinpath("prompts", name + ".txt").read_text(encoding="utf-8")


def feedback_prompt_text(extraction_prompt: str) -> str:
    if extraction_prompt not in EXTRACTION_PROMPTS:
        raise ValueError(f"Unknown extraction prompt: {extraction_prompt}")
    base = prompt_text("feedback")
    if extraction_prompt in FEEDBACK_ADDENDA:
        return base + "\n" + prompt_text(FEEDBACK_ADDENDA[extraction_prompt])
    return base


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
