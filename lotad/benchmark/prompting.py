"""Keep source evidence, labels, and historical predictions strictly separated."""

from __future__ import annotations

import json
from importlib.resources import files

from lotad.agents import metadata_api
from lotad.benchmark.models import Candidate, Case, Extraction, candidate_key


def prompt_text(name: str) -> str:
    if name not in {"legacy_corrected", "simplified", "feedback"}:
        raise ValueError(f"Unknown prompt: {name}")
    if name != "legacy_corrected":
        return metadata_api.prompt_text(name)
    return files("lotad.benchmark").joinpath("prompts", name + ".txt").read_text()


def extraction_input(case: Case) -> str:
    return json.dumps(case.video.model_dump(mode="json"), ensure_ascii=False)


def candidate_input(candidate: Candidate) -> dict:
    return {"key": candidate_key(candidate), **candidate.model_dump(mode="json")}


def feedback_input(case: Case, extraction: Extraction) -> str:
    return metadata_api.feedback_input(case.video, extraction, case.candidates)
