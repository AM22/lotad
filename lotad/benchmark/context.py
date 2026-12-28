"""Build a separate, offline comments condition without modifying frozen base inputs."""

from __future__ import annotations

from typing import Any

from pydantic import Field

from lotad.benchmark.models import Dataset, Labels, Record
from lotad.benchmark.runner import evidence_hash


class CommentEvidence(Record):
    comments: list[str] = Field(min_length=1)
    provenance: list[str] = Field(min_length=1)
    # An explicit condition-specific answer key, never part of video/model input.
    label_updates: dict[str, Any] = Field(default_factory=dict)


class CommentSupplement(Record):
    base_evidence_hash: str
    cases: dict[str, CommentEvidence]


def with_comments(dataset: Dataset, supplement: CommentSupplement) -> Dataset:
    """Controlled information comparison; not a simulation of adaptive tool requests."""
    if evidence_hash(dataset) != supplement.base_evidence_hash:
        raise ValueError("Comment supplement does not match the frozen source evidence")
    unknown = set(supplement.cases) - {c.id for c in dataset.cases}
    if unknown:
        raise ValueError(f"Unknown comment case IDs: {sorted(unknown)}")
    result = dataset.model_copy(deep=True)
    result.name += " / frozen comments"
    result.selection_notes += (
        " Separate comments condition: selected user-provided comments are visible up front. "
        "This measures information value, not adaptive comment-request behavior or its latency."
    )
    for case in result.cases:
        if case.id not in supplement.cases:
            continue
        item = supplement.cases[case.id]
        if case.video.comments:
            raise ValueError(f"Refusing to replace existing comments in {case.id}")
        case.video.comments = item.comments.copy()
        labels = case.labels.model_dump()
        labels.update(item.label_updates)
        labels["evidence"] = [*labels["evidence"], *item.provenance]
        case.labels = Labels.model_validate(labels)
    return result
