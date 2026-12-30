"""Versioned, provider-independent experiment and evidence contracts."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any, Literal

from pydantic import Field, model_validator

from lotad.agents.shared_contracts import (
    Candidate as Candidate,
)
from lotad.agents.shared_contracts import (
    Decision as Decision,
)
from lotad.agents.shared_contracts import (
    Extraction as Extraction,
)
from lotad.agents.shared_contracts import (
    Outcome as Outcome,
)
from lotad.agents.shared_contracts import (
    Record as Record,
)
from lotad.agents.shared_contracts import (
    Track as Track,
)
from lotad.agents.shared_contracts import (
    Video as Video,
)
from lotad.agents.shared_contracts import (
    digest as digest,
)
from lotad.agents.shared_contracts import (
    strict_schema as strict_schema,
)


class SeverityWeights(Record):
    """Relative error costs; reporting can change these without new model calls."""

    unnecessary_review: float = Field(default=1, gt=0, allow_inf_nan=False)
    false_stub: float = Field(default=5, gt=0, allow_inf_nan=False)
    false_match: float = Field(default=10, gt=0, allow_inf_nan=False)
    version_mismatch: float = Field(default=2, gt=0, allow_inf_nan=False)
    failure: float = Field(default=1, gt=0, allow_inf_nan=False)
    mistaken_exclusion: float = Field(default=5, gt=0, allow_inf_nan=False)


class Labels(Record):
    status: Literal["provisional", "reviewed"] = "provisional"
    outcome: Outcome | None = None
    confidence: Literal["high", "medium", "low"] = "low"
    catalog_status: Literal["present", "not_found", "uncertain", "not_applicable"] = "uncertain"
    checked_at: str | None = None
    rationale: str = ""
    review_flags: list[str] = Field(default_factory=list)
    verification_refs: list[str] = Field(default_factory=list)
    # Reviewer-known facts that may require visuals, comments or later catalog lookup.
    # These never enter model requests and are not extraction targets.
    reference_facts: dict[str, Any] = Field(default_factory=dict)
    input_limits: list[str] = Field(default_factory=list)
    # Explicitly reviewed close versions: still wrong, but less severe than unrelated matches.
    related_version_matches: list[list[str]] = Field(default_factory=list)
    forbidden_original_song_names: list[str] = Field(default_factory=list)
    # Extraction fields that must be correct for a usable stub proposal.
    stub_fields: list[str] = Field(default_factory=list)
    video_type: str | None = None
    # Each group is one acceptable spelling of the full expected value.
    fields: dict[str, list[Any]] = Field(default_factory=dict)
    # Catalog truth, independent of frozen-pool coverage. [[]] means no match is required.
    acceptable_matches: list[list[str]] | None = None
    evidence: list[str] = Field(default_factory=list)
    reviewer: str | None = None

    @model_validator(mode="after")
    def reviewed_has_evidence(self) -> Labels:
        if self.status == "reviewed" and (not self.reviewer or not self.evidence):
            raise ValueError("Reviewed labels need a reviewer and evidence")
        if self.status == "reviewed" and (self.outcome is None or self.review_flags):
            raise ValueError("Reviewed labels need an outcome and cleared review flags")
        if self.outcome == "match" and (
            not self.acceptable_matches
            or any(not ids for ids in self.acceptable_matches)
            or self.catalog_status != "present"
        ):
            raise ValueError("Match truth requires catalog IDs and catalog_status=present")
        if self.outcome in {"stub", "review", "exclude"} and self.acceptable_matches != [[]]:
            raise ValueError("Non-match outcomes must use acceptable_matches=[[]]")
        if self.outcome == "stub" and (
            self.catalog_status != "not_found"
            or not self.checked_at
            or not self.evidence
            or not self.stub_fields
            or not set(self.stub_fields) <= set(self.fields)
        ):
            raise ValueError("Stub truth needs dated search evidence and annotated required fields")
        if self.acceptable_matches == []:
            raise ValueError("Use [[]] for abstention, or null for unannotated matches")
        if any(
            not re.fullmatch(r"(?:song|album):[1-9]\d*", key)
            for group in [*(self.acceptable_matches or []), *self.related_version_matches]
            for key in group
        ):
            raise ValueError("Catalog IDs must be song:ID or album:ID")
        if any(
            not group or group in (self.acceptable_matches or [])
            for group in self.related_version_matches
        ):
            raise ValueError("Related versions must be nonempty and distinct from correct matches")
        if set(self.fields) - set(Extraction.model_fields):
            raise ValueError("Unknown annotated extraction field")
        if any(not acceptable for acceptable in self.fields.values()):
            raise ValueError("Each annotated field needs at least one acceptable value")
        return self


class Case(Record):
    id: str
    tags: list[str]
    selection_reason: str
    video: Video
    task_ids: list[int] = Field(default_factory=list)
    historical: dict[str, Any] = Field(default_factory=dict)
    candidates: list[Candidate] = Field(default_factory=list)
    candidates_frozen: bool = False
    candidate_provenance: list[str] = Field(default_factory=list)
    labels: Labels = Field(default_factory=Labels)

    @model_validator(mode="after")
    def unique_candidates(self) -> Case:
        keys = [candidate_key(c) for c in self.candidates]
        if len(keys) != len(set(keys)):
            raise ValueError(f"Duplicate candidate keys in {self.id}")
        return self


class Dataset(Record):
    schema_version: int = 1
    name: str
    captured_at: str
    selection_notes: str
    cases: list[Case]

    @model_validator(mode="after")
    def unique_cases(self) -> Dataset:
        ids = [c.id for c in self.cases]
        videos = [c.video.video_id for c in self.cases]
        if len(ids) != len(set(ids)) or len(videos) != len(set(videos)):
            raise ValueError("Case IDs and video IDs must be unique")
        return self


class Prices(Record):
    # USD per million tokens; versioned in the matrix, never fetched during a run.
    input: float = Field(ge=0)
    output: float = Field(ge=0)
    cache_read: float = Field(ge=0)
    cache_write: float = Field(ge=0)


class ModelSpec(Record):
    name: str
    provider: Literal["anthropic", "openai"]
    model: str
    efforts: list[Literal["none", "low", "medium", "high"]]
    thinking: Literal["disabled", "between_tools", "reasoning"]
    prices: Prices
    baseline: bool = False
    notes: str = ""

    @model_validator(mode="after")
    def compatible_settings(self) -> ModelSpec:
        if self.provider == "openai":
            if self.thinking == "disabled" and self.efforts != ["none"]:
                raise ValueError("OpenAI thinking off requires effort=none, not low/medium")
            if self.thinking == "between_tools":
                raise ValueError("between_tools is an Anthropic setting")
        elif "none" in self.efforts or self.thinking == "reasoning":
            raise ValueError("Use Anthropic effort levels and its explicit thinking mode")
        return self


class Matrix(Record):
    version: str
    prices_as_of: str
    source_urls: list[str]
    models: list[ModelSpec]
    prompts: list[Literal["legacy_corrected", "simplified", "simplified_old", "simplified_v2"]]
    feedback: list[bool]
    max_output_tokens: int = Field(default=4096, ge=256, le=32768)
    cache: bool = True


class Variant(Record):
    model: ModelSpec
    effort: str
    prompt: str
    feedback: bool

    @property
    def id(self) -> str:
        arm = "feedback" if self.feedback else "rules"
        return f"{self.model.name}/{self.effort}/{self.prompt}/{arm}"


class Usage(Record):
    input_tokens: int = Field(default=0, ge=0)  # uncached input only
    cache_read_tokens: int = Field(default=0, ge=0)
    cache_write_tokens: int = Field(default=0, ge=0)
    output_tokens: int = Field(default=0, ge=0)  # includes billed reasoning tokens
    reasoning_tokens: int = Field(default=0, ge=0)  # subset, never charged twice

    def cost(self, prices: Prices) -> float:
        return (
            self.input_tokens * prices.input
            + self.cache_read_tokens * prices.cache_read
            + self.cache_write_tokens * prices.cache_write
            + self.output_tokens * prices.output
        ) / 1_000_000


def candidate_key(candidate: Candidate) -> str:
    return f"{candidate.entity_type}:{candidate.id}"


def read_dataset(path: Path) -> Dataset:
    return Dataset.model_validate_json(path.read_text())


def variants(matrix: Matrix) -> list[Variant]:
    return [
        Variant(model=m, effort=e, prompt=p, feedback=f)
        for m in matrix.models
        for e in m.efforts
        for p in matrix.prompts
        for f in matrix.feedback
    ]
