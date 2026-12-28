"""Live catalog retrieval followed by the benchmark's structured feedback decision."""

from __future__ import annotations

import json
import logging
import re
import time
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, TypeVar

import httpx
from pydantic import BaseModel, ValidationError

from lotad.agents.llm_extractor import (
    CandidateMatch,
    LLMExtractor,
    MatchResult,
    VideoClassification,
    VideoType,
    _normalize_search_title,
)
from lotad.agents.metadata_api import build_openai_request, feedback_input, prompt_text
from lotad.agents.metadata_contracts import (
    Candidate,
    Decision,
    Extraction,
    Video,
    digest,
    validate_selection,
)
from lotad.config import Settings
from lotad.db.models import ConfidenceLevel
from lotad.ingestion.touhoudb_client import TouhouDBClient
from lotad.ingestion.touhoudb_models import AlbumDetail, ArtistForAlbum, ArtistForSong, SongDetail

if TYPE_CHECKING:
    from sqlalchemy import Connection

    from lotad.ingestion.youtube_client import YouTubeClient

logger = logging.getLogger(__name__)
OPENAI_URL = "https://api.openai.com/v1/responses"
Output = TypeVar("Output", bound=BaseModel)


class MetadataProviderError(RuntimeError):
    """A rejected, incomplete or invalid model response; never a catalog miss."""

    def __init__(self, message: str, *, http_status: int | None = None) -> None:
        super().__init__(message)
        self.http_status = http_status


def catalog_candidate(detail: SongDetail | AlbumDetail) -> Candidate:
    """Preserve credit roles and aliases so feedback can distinguish recordings."""
    artists: Sequence[ArtistForSong | ArtistForAlbum] = detail.artists
    names = [a.name or (a.artist.name if a.artist else "") for a in artists]
    return Candidate(
        id=detail.id,
        entity_type="album" if isinstance(detail, AlbumDetail) else "song",
        name=detail.name,
        aliases=[s.strip() for s in detail.additionalNames.split(",") if s.strip()],
        artist_names=list(dict.fromkeys(n for n in names if n)),
        artist_aliases=list(
            dict.fromkeys(
                name.strip()
                for a in artists
                if a.artist
                for name in a.artist.additionalNames.split(",")
                if name.strip()
            )
        ),
        artist_credits=[
            f"{name}: {getattr(a, 'effectiveRoles', a.roles)}"
            for name, a in zip(names, artists, strict=True)
        ]
        + (
            [f"Album {a.name}: {a.artistString}" for a in detail.albums if a.artistString]
            if isinstance(detail, SongDetail)
            else []
        ),
        album_names=[a.name for a in detail.albums] if isinstance(detail, SongDetail) else [],
        duration_seconds=(detail.lengthSeconds or None) if isinstance(detail, SongDetail) else None,
        song_type=detail.songType if isinstance(detail, SongDetail) else None,
        track_ids=[t.song.id for t in detail.tracks if t.song]
        if isinstance(detail, AlbumDetail)
        else [],
    )


class FeedbackExtractor(LLMExtractor):
    """Luna/none/simplified/feedback, retaining live artist-filtered retrieval."""

    async def _call(
        self, client: httpx.AsyncClient, stage: str, system: str, user: str, output: type[Output]
    ) -> tuple[Output, dict[str, Any]]:
        payload = build_openai_request(
            self._settings.openai_model,
            self._settings.openai_reasoning_effort,
            system,
            user,
            output,
            self._settings.ingestion_max_output_tokens,
            self._settings.ingestion_prompt_cache,
        )
        started = time.monotonic()
        # No implicit retry or fallback: a provider failure must not become a catalog decision.
        response = await client.post(
            OPENAI_URL,
            json=payload,
            headers={"Authorization": "Bearer " + self._settings.openai_api_key},
        )
        if response.status_code != 200:
            try:
                message = str(response.json()["error"]["message"])
            except (ValueError, KeyError, TypeError):
                message = "Provider returned an error without a JSON explanation"
            message = message.replace(self._settings.openai_api_key, "[redacted]")
            message = re.sub(r"sk-\S+", "[redacted]", message)[:2000]
            raise MetadataProviderError(
                f"OpenAI HTTP {response.status_code}: {message}", http_status=response.status_code
            )
        try:
            raw = response.json()
            if raw.get("status") != "completed":
                raise MetadataProviderError(f"OpenAI {stage} was incomplete or truncated")
            content = [
                c
                for item in raw.get("output", [])
                if item.get("type") == "message"
                for c in item.get("content", [])
            ]
            if any(c.get("type") == "refusal" for c in content):
                raise MetadataProviderError(f"OpenAI refused the {stage} request")
            text = "".join(c.get("text", "") for c in content if c.get("type") == "output_text")
            parsed = output.model_validate_json(text)
            usage = raw.get("usage") or {}
            metadata = {
                "stage": stage,
                "response_id": raw.get("id"),
                "model": raw.get("model"),
                "request_id": response.headers.get("x-request-id"),
                "request_hash": digest(payload),
                "prompt_hash": digest(system),
                "elapsed_seconds": time.monotonic() - started,
                "usage": {
                    k: usage[k]
                    for k in (
                        "input_tokens",
                        "output_tokens",
                        "input_tokens_details",
                        "output_tokens_details",
                    )
                    if k in usage
                },
            }
            return parsed, metadata
        except (ValueError, KeyError, TypeError, AttributeError, ValidationError) as exc:
            raise MetadataProviderError(f"OpenAI returned invalid {stage} output") from exc

    async def _artist_filters(self, extracted: Extraction, conn: Connection | None) -> list[int]:
        names = list(extracted.arranger_names)[:2] + list(extracted.vocalist_names)[:1]
        if extracted.circle_name:
            circle = re.sub(
                r"\s*\([^)]*\)",
                lambda m: "" if m.group().isascii() else m.group(),
                extracted.circle_name,
            ).strip()
            names.insert(0, circle)
        ids = []
        for name in dict.fromkeys(names):
            artist_id = await self._resolve_artist_id(name, conn)
            if artist_id and artist_id not in ids:
                ids.append(artist_id)
        return ids

    async def _candidates(
        self, extracted: Extraction, conn: Connection | None
    ) -> tuple[list[Candidate], dict[str, SongDetail | AlbumDetail], list[dict[str, Any]]]:
        details: dict[str, SongDetail | AlbumDetail] = {}
        searches: list[dict[str, Any]] = []
        if extracted.video_type in {"preview", "unknown"}:
            return [], details, searches
        filters = await self._artist_filters(extracted, conn)
        if extracted.video_type == "full_album":
            queries = [("album", extracted.album_title)]
        elif extracted.video_type == "composite_tracks":
            queries = [("song", t.title) for t in extracted.tracks]
        else:
            queries = [("song", extracted.song_title)]
        for entity, title in dict.fromkeys(queries):
            query = _normalize_search_title(title or "")
            if not query:
                continue
            for artist_id in [*filters, None]:
                if entity == "album":
                    found: list[Any] = await self._tdb.search_albums(
                        query, artist_id=artist_id, max_results=5
                    )
                else:
                    found = await self._tdb.search_songs(query, artist_id=artist_id, max_results=5)
                searches.append(
                    {
                        "entity": entity,
                        "query": query,
                        "artist_id": artist_id,
                        "ids": [d.id for d in found],
                    }
                )
                for detail in found:
                    details[f"{entity}:{detail.id}"] = detail
                if found:
                    break
        return [catalog_candidate(d) for d in details.values()], details, searches

    async def find_match(
        self,
        *,
        title: str,
        description: str,
        duration_seconds: int | None,
        channel_name: str | None = None,
        is_album_hint: bool = False,
        conn: Connection | None = None,
        youtube_video_id: str | None = None,
    ) -> MatchResult:
        if not self._settings.openai_api_key:
            raise ValueError("OPENAI_API_KEY is required for openai_feedback ingestion")
        video = Video(
            video_id=youtube_video_id or "",
            title=title,
            description=description,
            duration_seconds=duration_seconds,
            channel_name=channel_name,
            is_album_hint=is_album_hint,
        )
        extraction_prompt = (
            self._settings.ingestion_extraction_prompt_path.read_text(encoding="utf-8")
            if self._settings.ingestion_extraction_prompt_path
            else prompt_text("simplified")
        )
        feedback_prompt = (
            self._settings.ingestion_feedback_prompt_path.read_text(encoding="utf-8")
            if self._settings.ingestion_feedback_prompt_path
            else prompt_text("feedback")
        )
        async with httpx.AsyncClient(timeout=120) as client:
            extracted, extraction_meta = await self._call(
                client,
                "extraction",
                extraction_prompt,
                json.dumps(video.model_dump(mode="json"), ensure_ascii=False),
                Extraction,
            )
            candidates, details, searches = await self._candidates(extracted, conn)
            decision, decision_meta = await self._call(
                client,
                "feedback",
                feedback_prompt,
                feedback_input(video, extracted, candidates),
                Decision,
            )
        proposed = decision.model_dump()
        try:
            validate_selection(candidates, extracted, decision)
            if decision.action == "match" and extracted.video_type == "full_album":
                album = details[decision.matches[0]]
                if (
                    not isinstance(album, AlbumDetail)
                    or not album.tracks
                    or any(t.song is None for t in album.tracks)
                ):
                    raise ValueError("The selected album has an incomplete catalog track list")
        except ValueError as exc:
            decision = Decision(action="review", reason=f"Rejected feedback: {exc}")
        classification = VideoClassification.model_validate(extracted.model_dump())
        result = MatchResult(
            video_type=classification.video_type,
            confidence=ConfidenceLevel.HIGH if decision.action == "match" else ConfidenceLevel.LOW,
            classification=classification,
            decision=decision,
            llm_metadata={
                "backend": "openai_feedback",
                "model": self._settings.openai_model,
                "effort": self._settings.openai_reasoning_effort,
                "max_output_tokens": self._settings.ingestion_max_output_tokens,
                "prompt_cache": self._settings.ingestion_prompt_cache,
                "stages": [extraction_meta, decision_meta],
                "searches": searches,
                "candidates": [c.model_dump() for c in candidates],
                "proposed_decision": proposed,
            },
        )
        result.all_candidates = [self._display_candidate(d) for d in details.values()]
        if decision.action != "match":
            return result
        if result.video_type == VideoType.COMPOSITE_TRACKS:
            for track, key in zip(extracted.tracks, decision.matches, strict=True):
                result.track_results.append(
                    MatchResult(
                        video_type=VideoType.SINGLE_SONG,
                        confidence=ConfidenceLevel.HIGH,
                        best_match=self._display_candidate(details[key]),
                        classification=VideoClassification(
                            video_type=VideoType.SINGLE_SONG,
                            song_title=track.title,
                            circle_name=track.circle_name or extracted.circle_name,
                        ),
                    )
                )
        else:
            selected = details[decision.matches[0]]
            result.best_match = self._display_candidate(selected)
            if isinstance(selected, AlbumDetail):
                result.album_track_touhoudb_ids = [t.song.id for t in selected.tracks if t.song]
        return result

    @staticmethod
    def _display_candidate(detail: SongDetail | AlbumDetail) -> CandidateMatch:
        return CandidateMatch(
            touhoudb_id=detail.id,
            name=detail.name,
            artist_string=detail.artistString,
            duration_seconds=detail.lengthSeconds if isinstance(detail, SongDetail) else None,
            album_names=[a.name for a in detail.albums] if isinstance(detail, SongDetail) else [],
        )


@asynccontextmanager
async def ingestion_extractor(
    settings: Settings, tdb: TouhouDBClient, youtube: YouTubeClient | None = None
) -> AsyncIterator[LLMExtractor]:
    if settings.ingestion_llm_backend == "openai_feedback":
        extractor: LLMExtractor = FeedbackExtractor(settings, tdb, youtube_client=youtube)
    else:
        extractor = LLMExtractor(settings, tdb, youtube_client=youtube)
    try:
        yield extractor
    finally:
        await extractor.aclose()
