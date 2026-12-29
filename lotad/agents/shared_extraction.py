"""Models, search helpers and lifecycle shared by Claude and OpenAI ingestion."""

from __future__ import annotations

import difflib
import logging
import re
import unicodedata
from abc import ABC, abstractmethod
from enum import StrEnum
from typing import TYPE_CHECKING, Any

from pydantic import BaseModel, Field

from lotad.agents.shared_contracts import Decision
from lotad.config import Settings
from lotad.db.models import ConfidenceLevel
from lotad.ingestion.touhoudb_client import TouhouDBClient

if TYPE_CHECKING:
    from sqlalchemy import Connection

    from lotad.ingestion.youtube_client import YouTubeClient
logger = logging.getLogger(__name__)


class VideoType(StrEnum):
    SINGLE_SONG = "single_song"
    FULL_ALBUM = "full_album"
    COMPOSITE_TRACKS = "composite_tracks"
    EXCERPT = "excerpt"
    UNKNOWN = "unknown"

    @classmethod
    def _missing_(cls, value: object) -> VideoType | None:
        # Existing task data can retain the old spelling without a DB migration.
        return cls.EXCERPT if value == "preview" else None


class TrackInfo(BaseModel):
    title: str
    circle_name: str | None = None
    timestamp_seconds: int | None = None


class VideoClassification(BaseModel):
    """Structured output from the LLM classification step."""

    video_type: VideoType
    confidence_in_classification: ConfidenceLevel = ConfidenceLevel.MEDIUM

    # Single song / per-track fields
    song_title: str | None = None
    circle_name: str | None = None
    arranger_names: list[str] = Field(default_factory=list)
    vocalist_names: list[str] = Field(default_factory=list)
    lyricist_names: list[str] = Field(default_factory=list)

    # Album / release context
    album_title: str | None = None
    release_date: str | None = None
    release_event: str | None = None
    original_song_names: list[str] = Field(default_factory=list)
    original_game_name: str | None = None
    bpm: int | None = None

    # Composite tracks
    tracks: list[TrackInfo] = Field(default_factory=list)

    # Whether the recording is an independent composition (not an arrangement).
    # Songs that fall through to stub insertion are disproportionately original
    # compositions since they often won't be on TouhouDB.
    # null = uncertain; true = original; false = arrangement.
    is_original_composition: bool | None = None

    # Shared
    extraction_notes: str | None = None


class CandidateMatch(BaseModel):
    touhoudb_id: int
    name: str
    artist_string: str = ""
    duration_seconds: int | None = None
    album_names: list[str] = Field(default_factory=list)
    score: float = 0.0


class MatchResult(BaseModel):
    """Final result returned by find_match()."""

    video_type: VideoType
    confidence: ConfidenceLevel
    best_match: CandidateMatch | None = None
    all_candidates: list[CandidateMatch] = Field(default_factory=list)
    classification: VideoClassification
    # Full album: list of TouhouDB song IDs for all tracks
    album_track_touhoudb_ids: list[int] = Field(default_factory=list)
    # Composite: per-track sub-results
    track_results: list[MatchResult] = Field(default_factory=list)
    score_breakdown: dict[str, float] = Field(default_factory=dict)
    decision: Decision | None = None
    llm_metadata: dict[str, Any] = Field(default_factory=dict)


def _has_cjk(s: str) -> bool:
    """Return True if *s* contains any CJK / Hiragana / Katakana characters."""
    for ch in s:
        name = unicodedata.name(ch, "")
        if name.startswith(("CJK", "HIRAGANA", "KATAKANA")):
            return True
    return False


# Three specific field patterns that together indicate a fully-structured description.
# Pattern is liberal: anything before the keyword, optional filler between keyword and colon.
# e.g. "Song Title:", "Original title:", "Circle Name:", "Original:", "曲名："
_TITLE_FIELD_RE = re.compile(r"^[^\n]*(title|song)[^\n]*[:：]", re.IGNORECASE | re.MULTILINE)
_CIRCLE_FIELD_RE = re.compile(r"^[^\n]*circle[^\n]*[:：]", re.IGNORECASE | re.MULTILINE)
_ORIGINAL_FIELD_RE = re.compile(r"^[^\n]*original[^\n]*[:：]", re.IGNORECASE | re.MULTILINE)


def _description_is_sufficient(description: str) -> bool:
    """Return True when the description has all three key fields: title/song, circle, original.

    We offer ``request_more_context`` only when this returns False — i.e. when the
    description is genuinely sparse.  This is a Python-side gate so the decision
    is not left to the LLM's prompt adherence alone.

    Requires ALL THREE labeled fields to be present:
    - A title/song line:  [anything](title|song)[anything]:[anything]
    - A circle line:      [anything]circle[anything]:[anything]
    - An original line:   [anything]original[anything]:[anything]

    Insufficient when any of the three are missing, or description is empty/short.
    """
    if not description or len(description.strip()) < 30:
        return False
    return bool(
        _TITLE_FIELD_RE.search(description)
        and _CIRCLE_FIELD_RE.search(description)
        and _ORIGINAL_FIELD_RE.search(description)
    )


def _normalize_search_title(title: str) -> str:
    """Normalise a song title for use as a TouhouDB search query.

    Transformations applied **only to the search query** — the original
    ``song_title`` is preserved in ``VideoClassification`` for scoring.

    1. Strip square-bracket content entirely.  Square brackets in Touhou YouTube
       titles are always uploader annotations: ``[ENG SUBS]``, ``[Drumbeat Version]``,
       ``[Subbed]``, genre tags, etc.  They never appear in TouhouDB song titles.

    2. Strip round-bracket content that looks like a translation.  When the main
       title contains CJK characters and a parenthetical contains only Latin script,
       it is almost certainly a fan-supplied translation (e.g. ``サイアノタイプ (CYANOTYPE)``
       → ``サイアノタイプ``).  When the main title is already Latin the parenthetical
       is kept because it likely designates a remix/variant that IS on TouhouDB
       (e.g. ``MELO☆MELO MELTDOWN!! (Tsukasa Revival Mix)`` stays intact).

    3. Strip ASCII punctuation for more lenient matching.

    4. Collapse spaced-letter titles: ``H E A D L E S S`` → ``HEADLESS``.
       Some uploaders format titles by inserting a space between every character.
       With ``nameMatchMode=Words`` each single-letter token becomes an independent
       search term, effectively returning the entire TouhouDB catalogue and causing
       ReadTimeout on unfiltered searches.  When every whitespace-separated token
       is a single character (and there are at least 3 of them) the title is
       collapsed back to a continuous string before searching.
    """
    # 1. Strip all [...] annotations
    result = re.sub(r"\[.*?\]", "", title)

    # 2. Strip ASCII-only (...) when the surrounding text is CJK
    if _has_cjk(result):
        # Remove any parenthetical whose content is entirely ASCII (translation)
        result = re.sub(r"\([^)]*\)", lambda m: "" if m.group(0).isascii() else m.group(0), result)

    # 3. Strip ASCII punctuation for more lenient matching.
    #    Preserves spaces and all non-ASCII characters (CJK, Japanese kana/punct like ☆ ・ ～).
    #    Handles punctuation spacing, such as "Jump !" vs "Jump!".
    stripped = re.sub(r"[\x21-\x2F\x3A-\x40\x5B-\x60\x7B-\x7E]", " ", result)

    # Collapse extra whitespace left by the removals; fall back to pre-strip value if empty
    stripped = re.sub(r"\s+", " ", stripped).strip()
    final = stripped if stripped else re.sub(r"\s+", " ", result).strip()

    # 4. Collapse spaced-letter titles: "H E A D L E S S" → "HEADLESS"
    tokens = final.split()
    if len(tokens) >= 3 and all(len(t) == 1 for t in tokens):
        return "".join(tokens)

    return final


def _fuzzy_similarity(a: str, b: str) -> float:
    """SequenceMatcher ratio between two strings (case-insensitive, stripped)."""
    return difflib.SequenceMatcher(None, a.lower().strip(), b.lower().strip()).ratio()


class BaseExtractor(ABC):
    def __init__(
        self,
        settings: Settings,
        tdb_client: TouhouDBClient,
        *,
        youtube_client: YouTubeClient | None = None,
    ) -> None:
        self._settings = settings
        self._tdb = tdb_client
        self._yt = youtube_client

    async def aclose(self) -> None:
        """Close provider-owned resources when present."""
        return None

    @abstractmethod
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
        """Extract and match using this backend."""

    async def _resolve_artist_id(
        self,
        circle_name: str,
        conn: Connection | None,
    ) -> int | None:
        """
        Resolve a circle name to a TouhouDB artist ID.

        Search strategy (in order):
          1. Look up ``artists.touhoudb_id`` in our local DB by name (exact, then ILIKE).
             Most circles will already be present after bulk ingestion.
          2. Fall back to TouhouDB ``/api/artists`` text search.

        Returns the TouhouDB artist ID, or None if unresolvable.
        """
        import sqlalchemy as sa

        from lotad.db.models import artists as artists_table

        if conn is not None:
            # 1a. Exact name match
            row = conn.execute(
                sa.select(artists_table.c.touhoudb_id)
                .where(
                    artists_table.c.name == circle_name,
                    artists_table.c.touhoudb_id.isnot(None),
                )
                .limit(1)
            ).fetchone()
            if row:
                return row[0]

            # 1b. Case-insensitive ILIKE (handles minor capitalisation differences).
            # Use fetchone() not one_or_none() — duplicate artist rows with the same
            # name (or names that ILIKE-collide) would raise MultipleResultsFound.
            row = conn.execute(
                sa.select(artists_table.c.touhoudb_id)
                .where(
                    artists_table.c.name.ilike(circle_name),
                    artists_table.c.touhoudb_id.isnot(None),
                )
                .limit(1)
            ).fetchone()
            if row:
                return row[0]

        # 2. TouhouDB artist search fallback
        try:
            results = await self._tdb.search_artists(circle_name, max_results=3)
        except Exception as exc:
            logger.warning(
                "TouhouDB artist search failed for %r: %s — proceeding without artist_id filter",
                circle_name,
                exc,
            )
            return None

        if not results:
            logger.debug("TouhouDB artist search returned no results for %r", circle_name)
            return None

        def _artist_name_sim(artist: Any, query: str) -> float:
            """Max similarity across artist.name and all additionalNames variants."""
            names = [artist.name]
            for n in artist.additionalNames.split(","):
                n = n.strip()
                if n:
                    names.append(n)
            return max(_fuzzy_similarity(query, n) for n in names)

        # Pick the result whose name (or any additional name) is most similar to the query.
        # Checking additionalNames is essential for circles whose canonical TouhouDB name is
        # Japanese but the LLM extracted the romanized name (e.g. "Akatsuki Records" →
        # "暁Records" with additionalNames "Akatsuki Records, Dawn Records").
        best = max(results, key=lambda a: _artist_name_sim(a, circle_name))
        sim = _artist_name_sim(best, circle_name)
        if sim < 0.6:
            logger.debug(
                "Best TouhouDB artist match for %r is %r "
                "(additionalNames=%r, sim=%.2f < 0.6) — skipping",
                circle_name,
                best.name,
                best.additionalNames,
                sim,
            )
            return None  # Not confident enough to use

        logger.debug(
            "TouhouDB artist search: %r → id=%d %r (sim=%.2f)",
            circle_name,
            best.id,
            best.name,
            sim,
        )
        return best.id
