"""Bounded production feedback corrections, separate from frozen benchmark decisions."""

from __future__ import annotations

from typing import Literal

from pydantic import Field, field_validator

from lotad.agents.shared_contracts import Decision, Extraction, Record, Track


class MetadataCorrection(Record):
    field: Literal[
        "video_type",
        "confidence_in_classification",
        "song_title",
        "circle_name",
        "arranger_names",
        "vocalist_names",
        "lyricist_names",
        "album_title",
        "release_date",
        "release_event",
        "original_song_names",
        "original_game_name",
        "bpm",
        "tracks",
        "is_original_composition",
        "extraction_notes",
    ]
    value: str | bool | int | list[str] | list[Track] | None
    evidence: str = Field(min_length=1, max_length=1200)

    @field_validator("evidence")
    @classmethod
    def nonempty_evidence(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("A correction requires supporting evidence")
        return value


class FeedbackDecision(Decision):
    corrections: list[MetadataCorrection] = Field(default_factory=list, max_length=16)


def apply_corrections(
    original: Extraction, corrections: list[MetadataCorrection]
) -> tuple[Extraction, list[str]]:
    fields = [c.field for c in corrections]
    if len(fields) != len(set(fields)):
        raise ValueError("Duplicate metadata corrections are not allowed")
    values = original.model_dump(mode="json")
    values.update({c.field: c.model_dump(mode="json")["value"] for c in corrections})
    # Do not coerce a string to a boolean or accept a creator string in place of a list.
    corrected = Extraction.model_validate(values, strict=True)
    changed: list[str] = [
        name for name in fields if getattr(original, name) != getattr(corrected, name)
    ]
    return corrected, changed


def correction_prompt(base: str) -> str:
    """Adapt the initial production feedback call, leaving the frozen prompt unchanged.

    The final call deliberately uses the decision-only prompt again: its correction
    budget is exhausted. Extraction has separate instructions and no catalog tools.
    """
    base = base.replace(
        "Your decision cannot edit extraction. If a valid decision\n"
        "requires corrected classification or missing/incorrect stub metadata, request review.",
        "You may propose supported extraction corrections using the response contract below.",
    )
    return (
        base
        + """

Production response contract: include corrections (an empty list if unnecessary).
Each correction names one extraction field, its complete replacement value and a
brief supporting source quotation or catalog reference. Use null only to clear a
nullable field; use an empty list to clear a list. Evidence-supported corrections
may enable either a catalog match or a stub proposal. Do not invent or distort
metadata to force either outcome. A verified alias may normalize a name already
credited in the upload; keep uncertain identities unresolved.
Catalog artist type or identity alone does not prove a role on this recording.
For an album correction, check the upload's stated contents against the supplied
ordered album tracks; do not attach tracks absent from the video.
The proposed action is provisional when corrections change metadata. The pipeline
validates corrections, reruns relevant retrieval and asks for one final decision.
There is only one correction pass. Unresolved conflicts still require review.
"""
    )


RETRIEVAL_FIELDS = {
    "video_type",
    "song_title",
    "circle_name",
    "arranger_names",
    "vocalist_names",
    "album_title",
    "tracks",
}
