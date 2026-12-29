"""Shared extraction and candidate-decision contracts for ingestion and its benchmark."""

from __future__ import annotations

import hashlib
import json
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

Outcome = Literal["match", "stub", "review", "exclude"]


class Record(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Track(Record):
    title: str
    circle_name: str | None = None
    timestamp_seconds: int | None = None


class ExtractionFields(Record):
    confidence_in_classification: Literal["HIGH", "MEDIUM", "LOW"]
    song_title: str | None = None
    circle_name: str | None = None
    arranger_names: list[str] = Field(default_factory=list)
    vocalist_names: list[str] = Field(default_factory=list)
    lyricist_names: list[str] = Field(default_factory=list)
    album_title: str | None = None
    release_date: str | None = None
    release_event: str | None = None
    original_song_names: list[str] = Field(default_factory=list)
    original_game_name: str | None = None
    bpm: int | None = None
    tracks: list[Track] = Field(default_factory=list)
    is_original_composition: bool | None = None
    extraction_notes: str | None = None


class Extraction(ExtractionFields):
    """Frozen benchmark vocabulary, including the historical preview token."""

    video_type: Literal["single_song", "full_album", "composite_tracks", "preview", "unknown"]


class IngestionExtraction(ExtractionFields):
    """Production vocabulary distinguishes excerpts from complete music-video recordings."""

    video_type: Literal["single_song", "full_album", "composite_tracks", "excerpt", "unknown"]

    @field_validator("video_type", mode="before")
    @classmethod
    def legacy_preview(cls, value: Any) -> Any:
        return "excerpt" if value == "preview" else value


class Video(Record):
    video_id: str
    title: str
    description: str = ""
    channel_name: str | None = None
    duration_seconds: int | None = None
    is_album_hint: bool = False
    comments: list[str] = Field(default_factory=list)


class Candidate(Record):
    id: int
    entity_type: Literal["song", "album"] = "song"
    name: str
    aliases: list[str] = Field(default_factory=list)
    artist_names: list[str] = Field(default_factory=list)
    artist_aliases: list[str] = Field(default_factory=list)
    artist_credits: list[str] = Field(default_factory=list)
    album_names: list[str] = Field(default_factory=list)
    duration_seconds: int | None = None
    song_type: str | None = None
    track_ids: list[int] = Field(default_factory=list)


class Decision(Record):
    action: Outcome
    # Namespaced IDs avoid confusing album IDs with song IDs.
    matches: list[str] = Field(default_factory=list)
    reason: str

    @model_validator(mode="after")
    def decision_shape(self) -> Decision:
        if self.action == "match" and not self.matches:
            raise ValueError("match requires at least one candidate")
        if self.action != "match" and self.matches:
            raise ValueError("Only match can contain selected matches")
        if len(set(self.matches)) != len(self.matches):
            raise ValueError("Duplicate selections are not allowed")
        return self


def digest(value: Any) -> str:
    if isinstance(value, BaseModel):
        value = value.model_dump(mode="json")
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, ensure_ascii=False).encode()
    ).hexdigest()


def strict_schema(model: type[BaseModel]) -> dict[str, Any]:
    """Both APIs require all object keys, with null representing optional values."""
    schema = model.model_json_schema()

    def visit(value: Any) -> None:
        if isinstance(value, dict):
            value.pop("default", None)
            if value.get("type") == "object":
                value["additionalProperties"] = False
                value["required"] = list(value.get("properties", {}))
            for nested in value.values():
                visit(nested)
        elif isinstance(value, list):
            for nested in value:
                visit(nested)

    visit(schema)
    return schema


def stub_ready(extraction: Extraction | IngestionExtraction | None) -> bool:
    """Minimum proposal payload; catalog absence is separately verified in gold labels."""
    return bool(
        extraction
        and extraction.video_type == "single_song"
        and extraction.song_title
        and extraction.song_title.strip()
        and (extraction.arranger_names or extraction.circle_name)
        and (extraction.original_song_names or extraction.is_original_composition is True)
    )


def validate_selection(
    candidates: list[Candidate], extraction: Extraction | IngestionExtraction, decision: Decision
) -> None:
    allowed = {f"{c.entity_type}:{c.id}" for c in candidates}
    if not set(decision.matches) <= allowed:
        raise ValueError("Feedback selected an ID outside the supplied candidate pool")
    if decision.action == "match" and extraction.video_type in {"preview", "excerpt", "unknown"}:
        raise ValueError("Excerpts/unknown cannot be automatically ingested")
    if decision.action == "stub" and not stub_ready(extraction):
        raise ValueError("Stub proposal needs a single title, creator and source/original evidence")
    if decision.action != "match":
        return
    if extraction.video_type in {"single_song", "full_album"}:
        entity = "album" if extraction.video_type == "full_album" else "song"
        if len(decision.matches) != 1 or not decision.matches[0].startswith(entity + ":"):
            raise ValueError(f"Expected exactly one {entity} candidate")
    if extraction.video_type == "composite_tracks" and (
        not extraction.tracks
        or len(decision.matches) != len(extraction.tracks)
        or any(not key.startswith("song:") for key in decision.matches)
    ):
        raise ValueError("Composite requires a song candidate for every identified recording")
