"""Core ingestion pipeline: YouTube playlist → TouhouDB → LOTAD database.

The pipeline processes one playlist item at a time:
1. Upsert the ``youtube_videos`` row.
2. Look up the song in TouhouDB — bulk-first, per-video fallback:
   a. Before the per-video loop, call ``bulk_match_playlist`` once for the
      whole playlist.  This uses the ``/api/songLists/import`` endpoints and
      reduces TouhouDB API calls from O(N) to O(ceil(N/50)) for the lookup
      phase.
   b. For each video: if the bulk map has a match, call ``get_song(id)`` for
      full detail (artists/tags/albums).  Otherwise fall back to the
      per-video ``/songs/byPv`` lookup.
3. On match: map the song (and album if album video) to the DB, then
   create a ``playlist_songs`` row.
4. On no match: create an ``INGEST_FAILED`` task for manual follow-up
   (LLM fallback will be wired in during M4).

Special cases:
- Deleted/private videos (``item.is_available = False``): a ``DROPPED_VIDEO``
  task is created immediately without attempting a TouhouDB lookup.

All DB writes for a single video are wrapped in a single transaction.
Failures on individual videos are caught, logged, and do not abort the run.
"""

from __future__ import annotations

import json
import logging
import re as _re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import sqlalchemy as sa
from sqlalchemy import Connection
from sqlalchemy.dialects.postgresql import insert as pg_insert

from lotad.agents.shared_extraction import VideoType
from lotad.config import Settings, get_settings
from lotad.db.models import (
    SourceType,
    TaskStatus,
    TaskType,
    playlist_songs,
    playlists,
    songs,
    tasks,
    youtube_videos,
)
from lotad.db.session import get_engine
from lotad.ingestion.http_client import CircuitBreakerOpen
from lotad.ingestion.playlist_assignments import retire_composite_playlist_links
from lotad.ingestion.touhoudb_client import TouhouDBClient
from lotad.ingestion.youtube_client import PlaylistItem, YouTubeClient
from lotad.sync.touhoudb_ingest import apply_touhoudb_detail

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Album-video heuristics
# ---------------------------------------------------------------------------

# Patterns that reliably signal a multi-track composite video.
# Deliberately conservative — false positives (tagging a single track as
# composite) are worse than false negatives because they suppress the
# INDIVIDUAL_VIDEO source type.
#
# Excluded on purpose:
#   \bm3\b    — uploaders commonly include "M3" in single-song titles to
#               indicate the event where it was released (not that it's a
#               full album video)
#   \bc\d+\b  — same rationale for Comiket event numbers
_ALBUM_TITLE_PATTERNS = [
    r"\bfull\s+album\b",
    r"\bfull\s+arrange\b",
    # Crossfade / XFD demo videos — always composite
    r"\bxfd\b",
    r"\bx-?fade\b",
    r"\bcrossfade\b",
    r"クロスフェード",  # katakana "crossfade"
    # Composite title pattern: "Song A + Song B"
    # Space-plus-space is rare in single-song titles
    r" \+ ",
]

_ALBUM_RE = _re.compile(
    "|".join(_ALBUM_TITLE_PATTERNS),
    _re.IGNORECASE,
)

# 19:30 = 1170 seconds.  Chosen empirically:
#   - Longest known single arrangement: ~19:00 (OgS-ScUoN5M)
#   - Shortest known full-album video: ~20:00
# This threshold sits cleanly between the two populations.
_ALBUM_DURATION_THRESHOLD_SECONDS = 1170


def is_album_video(item: PlaylistItem) -> bool:
    """
    Return True if the playlist item looks like a multi-track composite video.

    Heuristics (any one is sufficient):
    - Duration ≥ 19:30 (1170 s)
    - Title contains a known composite-video indicator pattern

    Note: YouTube Premium / members-only videos may report duration_seconds=None
    even for long videos.  Those are treated as non-album (conservative default).
    """
    if (
        item.duration_seconds is not None
        and item.duration_seconds >= _ALBUM_DURATION_THRESHOLD_SECONDS
    ):
        return True
    return bool(_ALBUM_RE.search(item.title))


def extract_timestamps(description: str) -> list[tuple[int, str]]:
    """
    Parse timestamp lines from a YouTube video description.

    Recognises ``MM:SS`` and ``HH:MM:SS`` followed by a track title.
    Returns ``[(seconds, title), ...]`` sorted by timestamp ascending.

    Currently used to enrich ``INGEST_FAILED`` task data for unmatched album
    videos (M4 LLM fallback reads ``extracted_timestamps`` from task data).

    TODO (M3 composite-video path): also call this in the *matched* album path
    and pass the result to ``map_album_to_db`` so that
    ``album_tracks.youtube_timestamp_seconds`` is populated for each track,
    enabling per-track playback links.
    """
    # "MM:SS Title" — timestamp at start of chapter line (standard YouTube chapters)
    forward = _re.compile(r"(?:(\d{1,2}):)?(\d{1,2}):(\d{2})[ \t]+[.\-–—|]?[ \t]*(.+)")
    # "Title MM:SS" — timestamp at end of line (common album video format)
    reverse = _re.compile(
        r"^(.+?)\s+(?:(\d{1,2}):)?(\d{1,2}):(\d{2})\s*$",
        _re.MULTILINE,
    )

    def _to_seconds(h: str | None, m: str, s: str) -> int:
        return int(h or 0) * 3600 + int(m) * 60 + int(s)

    results: list[tuple[int, str]] = []
    for m in forward.finditer(description):
        results.append((_to_seconds(m.group(1), m.group(2), m.group(3)), m.group(4).strip()))

    if not results:
        for m in reverse.finditer(description):
            results.append((_to_seconds(m.group(2), m.group(3), m.group(4)), m.group(1).strip()))

    return sorted(results)


# ---------------------------------------------------------------------------
# Checkpoint helpers
# ---------------------------------------------------------------------------


def _load_checkpoint(path: str) -> dict:
    try:
        return json.loads(Path(path).read_text())
    except (FileNotFoundError, json.JSONDecodeError):
        return {}


def _save_checkpoint(path: str, data: dict) -> None:
    Path(path).write_text(json.dumps(data, indent=2))


# ---------------------------------------------------------------------------
# Core pipeline
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class VideoIngestResult:
    """Distinguish a catalog match from applying its playlist assignment."""

    matched: bool
    playlist_association_skipped: bool = False


class IngestPipeline:
    """
    Orchestrates ingestion of a YouTube playlist into LOTAD.

    Usage::

        async with IngestPipeline(settings) as pipeline:
            stats = await pipeline.ingest_playlist(playlist_id, limit=100)
    """

    def __init__(self, settings: Settings | None = None) -> None:
        self._settings = settings or get_settings()
        self._engine = get_engine()

    async def __aenter__(self) -> IngestPipeline:
        self._tdb = TouhouDBClient.from_settings(self._settings)
        await self._tdb.__aenter__()
        self._yt = YouTubeClient(self._settings)
        return self

    async def __aexit__(self, *args: object) -> None:
        await self._tdb.__aexit__(*args)

    # ------------------------------------------------------------------
    # Public entry points
    # ------------------------------------------------------------------

    async def ingest_playlist(
        self,
        playlist_id: str,
        *,
        resume: bool = False,
        limit: int | None = None,
        progress_callback: Any | None = None,
    ) -> dict:
        """
        Ingest all videos in a YouTube playlist.

        Returns a stats dict: {matched, unmatched, errors, skipped}.
        """
        checkpoint = _load_checkpoint(self._settings.ingestion_checkpoint_path)
        resume_position = checkpoint.get(playlist_id, -1) if resume else -1

        # Resolve playlist DB id
        with self._engine.connect() as conn:
            row = conn.execute(
                sa.select(playlists.c.id).where(playlists.c.youtube_playlist_id == playlist_id)
            ).one_or_none()
        playlist_db_id: int | None = row.id if row else None

        stats = {"matched": 0, "unmatched": 0, "errors": 0, "skipped": 0}
        processed = 0

        items = list(self._yt.list_playlist_items(playlist_id, limit=limit))
        total = len(items)

        # Bulk-match the whole playlist against TouhouDB in O(ceil(N/50)) calls.
        #
        # Both the bulk endpoint and the per-video /songs/byPv endpoint use
        # identical PV-lookup logic (exact match on pvService+pvId).  A miss
        # in the bulk result is therefore authoritative — calling /songs/byPv
        # for unmatched videos would never find anything new.
        #
        # Convention used throughout this method and ingest_video:
        #   bulk_map = None  →  bulk failed; fall back to per-video lookup
        #   bulk_map = dict  →  bulk succeeded; its result is authoritative
        #                       (matched → get_song, unmatched → INGEST_FAILED)
        bulk_map: dict[str, int] | None
        try:
            bulk_map = await self._tdb.bulk_match_playlist(playlist_id)
            logger.info(
                "Bulk pre-match: %d/%d videos have a TouhouDB entry",
                len(bulk_map),
                total,
            )
        except Exception:
            logger.warning(
                "bulk_match_playlist failed; falling back to per-video lookup for all %d items",
                total,
                exc_info=True,
            )
            bulk_map = None

        for item in items:
            if resume and item.position <= resume_position:
                stats["skipped"] += 1
                continue

            if progress_callback:
                progress_callback(processed, total, item.title)

            try:
                matched = await self.ingest_video(
                    item,
                    playlist_db_id=playlist_db_id,
                    bulk_match=bulk_map,
                )
                if matched:
                    stats["matched"] += 1
                else:
                    stats["unmatched"] += 1
            except Exception:
                logger.exception("Error ingesting video %s (%r)", item.video_id, item.title)
                stats["errors"] += 1
                # Create INGEST_FAILED task
                self._create_ingest_failed_task(item)

            processed += 1

            # Save checkpoint every 10 videos
            if processed % 10 == 0:
                checkpoint[playlist_id] = item.position
                _save_checkpoint(self._settings.ingestion_checkpoint_path, checkpoint)

        # Final checkpoint save
        checkpoint[playlist_id] = items[-1].position if items else resume_position
        _save_checkpoint(self._settings.ingestion_checkpoint_path, checkpoint)

        return stats

    async def ingest_video(
        self,
        item: PlaylistItem,
        *,
        playlist_db_id: int | None = None,
        bulk_match: dict[str, int] | None = None,
        video_type_hint: VideoType | None = None,
        youtube_timestamp_seconds: int | None = None,
    ) -> bool:
        """Ingest a video, returning whether a TouhouDB match was found.

        A composite deferred to an existing standalone assignment still counts
        as matched. Use ``ingest_video_result`` to report that distinction.
        """
        result = await self.ingest_video_result(
            item,
            playlist_db_id=playlist_db_id,
            bulk_match=bulk_match,
            video_type_hint=video_type_hint,
            youtube_timestamp_seconds=youtube_timestamp_seconds,
        )
        return result.matched

    async def ingest_video_result(
        self,
        item: PlaylistItem,
        *,
        playlist_db_id: int | None = None,
        bulk_match: dict[str, int] | None = None,
        video_type_hint: VideoType | None = None,
        youtube_timestamp_seconds: int | None = None,
    ) -> VideoIngestResult:
        """
        Ingest a single YouTube video.

        Args:
            item: playlist item from the YouTube client.
            playlist_db_id: internal DB id of the playlist this video belongs to.
            bulk_match: result of a prior ``bulk_match_playlist`` call, or ``None``
                if the bulk call failed / was not attempted.
                - ``None``           → per-video ``/songs/byPv`` fallback
                - ``{...}`` (dict)   → authoritative; video in map → ``get_song()``,
                                       video absent → immediate INGEST_FAILED (both
                                       endpoints use identical PV-lookup logic so a
                                       bulk miss is a definitive miss)
            video_type_hint: explicit video type from the LLM (used by the
                composite resolution path to override the ``is_album_video``
                heuristic and suppress spurious duration-mismatch tasks).
            youtube_timestamp_seconds: timestamp within the video where this
                particular song starts (for composite / album videos).  Written
                to ``playlist_songs.youtube_timestamp_seconds``.

        Returns the catalog-match result and whether standalone precedence
        skipped the playlist assignment. Song metadata can still be refreshed.
        """
        playlist_association_skipped = False
        with self._engine.begin() as conn:
            # 0. Deleted / private videos: record the stub and create a task.
            if not item.is_available:
                yt_video_id = self._upsert_youtube_video(item, conn)
                self._create_task(
                    TaskType.DROPPED_VIDEO,
                    f"Deleted or private video still in playlist: {item.video_id!r}",
                    {
                        "video_id": item.video_id,
                        "title": item.title,
                        "position": item.position,
                        "playlist_db_id": playlist_db_id,
                        "source_playlist_db_id": playlist_db_id,
                        "note": (
                            "YouTube returned a deleted/private stub; video is no longer accessible"
                        ),
                    },
                    conn,
                    related_video_id=yt_video_id,
                )
                logger.info(
                    "Dropped video %s (%r) — created DROPPED_VIDEO task", item.video_id, item.title
                )
                return VideoIngestResult(matched=False)

            # 1. Upsert youtube_videos row
            yt_video_id = self._upsert_youtube_video(item, conn)

            # 2. Look up in TouhouDB.
            #
            #   bulk_match is None   → bulk failed; use per-video /songs/byPv
            #   video_id IN bulk     → bulk matched; fetch full detail via get_song()
            #   video_id NOT IN bulk → bulk ran and found nothing; both endpoints
            #                          use identical PV-lookup logic so /songs/byPv
            #                          would return the same null — skip it and
            #                          treat as unmatched immediately
            try:
                if bulk_match is None:
                    song_detail = await self._tdb.lookup_by_youtube_url(item.video_id)
                elif item.video_id in bulk_match:
                    song_detail = await self._tdb.get_song(bulk_match[item.video_id])
                else:
                    song_detail = None  # authoritative miss from bulk
            except CircuitBreakerOpen:
                logger.warning("TouhouDB circuit breaker open; skipping video %s", item.video_id)
                self._create_task(
                    TaskType.TOUHOUDB_UNREACHABLE,
                    f"Circuit breaker open for {item.video_id}",
                    {"video_id": item.video_id},
                    conn,
                    related_video_id=yt_video_id,
                )
                return VideoIngestResult(matched=False)

            if song_detail is None:
                # No TouhouDB match — create a task for manual review (M4 LLM
                # fallback will process these).  Pre-compute album heuristics
                # so M4 can use them without re-fetching YouTube metadata.
                album = is_album_video(item)
                task_data: dict = {
                    "video_id": item.video_id,
                    "title": item.title,
                    "is_album": album,
                    "playlist_db_id": playlist_db_id,
                }
                if album and item.description:
                    timestamps = extract_timestamps(item.description)
                    if timestamps:
                        task_data["extracted_timestamps"] = timestamps
                self._create_task(
                    TaskType.INGEST_FAILED,
                    f"No TouhouDB match: {item.title!r}",
                    task_data,
                    conn,
                    related_video_id=yt_video_id,
                )
                return VideoIngestResult(matched=False)

            # Determine composite flag: prefer explicit hint over heuristic.
            # Used by both integrity checks (suppress duration mismatch) and
            # the playlist_songs source_type assignment below.
            is_composite = (
                video_type_hint in (VideoType.FULL_ALBUM, VideoType.COMPOSITE_TRACKS)
                if video_type_hint is not None
                else is_album_video(item)
            )

            # 3-5. Map song + albums + originals + integrity (shared with sync/refresh)
            song_id = await apply_touhoudb_detail(
                song_detail,
                conn,
                self._tdb,
                create_task=self._create_task,
                integrity_yt_video_id=yt_video_id,
                integrity_item=item,
                is_composite=is_composite,
            )

            # 6. Create playlist_songs row (if playlist known)
            if playlist_db_id is not None:
                source = SourceType.COMPOSITE_VIDEO if is_composite else SourceType.INDIVIDUAL_VIDEO
                assigned = self._upsert_playlist_song(
                    song_id=song_id,
                    playlist_db_id=playlist_db_id,
                    yt_video_id=yt_video_id,
                    source=source,
                    youtube_timestamp_seconds=youtube_timestamp_seconds,
                    conn=conn,
                )
                playlist_association_skipped = not assigned

        return VideoIngestResult(
            matched=True, playlist_association_skipped=playlist_association_skipped
        )

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _upsert_youtube_video(self, item: PlaylistItem, conn: Connection) -> int:
        stmt = (
            pg_insert(youtube_videos)
            .values(
                video_id=item.video_id,
                title=item.title,
                channel_id=item.channel_id or None,
                channel_name=item.channel_name or None,
                description=item.description or None,
                duration_seconds=item.duration_seconds,
                is_available=item.is_available,
                published_at=item.published_at,
            )
            .on_conflict_do_update(
                index_elements=["video_id"],
                set_={
                    "title": item.title,
                    "channel_id": item.channel_id or None,
                    "channel_name": item.channel_name or None,
                    "duration_seconds": item.duration_seconds,
                    "is_available": item.is_available,
                    "published_at": sa.func.coalesce(
                        item.published_at, youtube_videos.c.published_at
                    ),
                    "updated_at": sa.func.now(),
                },
            )
            .returning(youtube_videos.c.id)
        )
        return conn.execute(stmt).scalar_one()

    def _upsert_playlist_song(
        self,
        *,
        song_id: int,
        playlist_db_id: int,
        yt_video_id: int,
        source: SourceType,
        conn: Connection,
        youtube_timestamp_seconds: int | None = None,
    ) -> bool:
        """Return False only when an existing standalone assignment takes precedence."""
        # Serialize assignments of the same song, including its first playlist link.
        conn.execute(sa.select(songs.c.id).where(songs.c.id == song_id).with_for_update()).one()
        if source == SourceType.COMPOSITE_VIDEO:
            individual = conn.execute(
                sa.select(playlist_songs.c.id)
                .where(
                    playlist_songs.c.song_id == song_id,
                    playlist_songs.c.source_type == SourceType.INDIVIDUAL_VIDEO,
                    playlist_songs.c.removed_at.is_(None),
                )
                .limit(1)
            ).first()
            if individual is not None:
                retire_composite_playlist_links(conn, song_id)
                logger.info(
                    "Keeping standalone playlist assignment for song %d; "
                    "skipping composite assignment to playlist %d",
                    song_id,
                    playlist_db_id,
                )
                return False

        # Check for existing active entry (removed_at IS NULL)
        existing = conn.execute(
            sa.select(playlist_songs.c.id, playlist_songs.c.youtube_video_id).where(
                sa.and_(
                    playlist_songs.c.song_id == song_id,
                    playlist_songs.c.playlist_id == playlist_db_id,
                    playlist_songs.c.removed_at.is_(None),
                )
            )
        ).one_or_none()

        if existing:
            # The earlier check prevents a composite from replacing a standalone upload.
            conn.execute(
                playlist_songs.update()
                .where(playlist_songs.c.id == existing.id)
                .values(
                    youtube_video_id=yt_video_id,
                    source_type=source,
                    youtube_timestamp_seconds=youtube_timestamp_seconds,
                )
            )
            retire_composite_playlist_links(conn, song_id)
            self._resolve_replaced_video_tasks(
                conn, song_id, playlist_db_id, existing.youtube_video_id, yt_video_id
            )
            return True

        # Mixed-source conflicts are automatic; equal-source conflicts still need review.
        other = conn.execute(
            sa.select(
                playlist_songs.c.id,
                playlist_songs.c.playlist_id,
                playlist_songs.c.source_type,
            )
            .where(
                sa.and_(
                    playlist_songs.c.song_id == song_id,
                    playlist_songs.c.playlist_id != playlist_db_id,
                    playlist_songs.c.source_type == source,
                    playlist_songs.c.removed_at.is_(None),
                )
            )
            .order_by(playlist_songs.c.id)
            .limit(1)  # Several other playlists are valid; one supplies the review context.
        ).one_or_none()

        if other:
            self._create_task(
                TaskType.DEDUPLICATE_SONGS,
                f"Song {song_id} appears in multiple playlists",
                {
                    "song_id": song_id,
                    "existing_playlist_id": other.playlist_id,
                    "existing_source_type": other.source_type,
                    "new_playlist_id": playlist_db_id,
                    "new_source_type": source.value,
                },
                conn,
                related_song_id=song_id,
            )

        conn.execute(
            pg_insert(playlist_songs)
            .values(
                song_id=song_id,
                playlist_id=playlist_db_id,
                youtube_video_id=yt_video_id,
                source_type=source,
                youtube_timestamp_seconds=youtube_timestamp_seconds,
            )
            .on_conflict_do_nothing()
        )
        retire_composite_playlist_links(conn, song_id)
        return True

    def _resolve_replaced_video_tasks(
        self,
        conn: Connection,
        song_id: int,
        playlist_db_id: int,
        old_video_id: int | None,
        new_video_id: int,
    ) -> None:
        """Resolve dropped tasks for an upload replaced in the same playlist."""
        if old_video_id is None or old_video_id == new_video_id:
            return
        replacement = conn.execute(
            sa.select(youtube_videos.c.video_id).where(
                youtube_videos.c.id == new_video_id,
                youtube_videos.c.is_available.is_(True),
            )
        ).scalar_one_or_none()
        if replacement is None:
            return
        # A composite upload remains unresolved until all of its tracks have replacements.
        old_link = conn.execute(
            sa.select(playlist_songs.c.id)
            .where(
                playlist_songs.c.playlist_id == playlist_db_id,
                playlist_songs.c.youtube_video_id == old_video_id,
                playlist_songs.c.removed_at.is_(None),
            )
            .limit(1)
        ).first()
        if old_link is not None:
            return
        candidates = (
            conn.execute(
                sa.select(tasks)
                .where(
                    tasks.c.task_type == TaskType.DROPPED_VIDEO,
                    tasks.c.status == TaskStatus.OPEN,
                    tasks.c.related_video_id == old_video_id,
                    sa.or_(tasks.c.related_song_id == song_id, tasks.c.related_song_id.is_(None)),
                )
                .with_for_update()
            )
            .mappings()
            .all()
        )
        for task in candidates:
            data = dict(task["data"] or {})
            source_playlist = data.get("source_playlist_db_id") or data.get("playlist_db_id")
            if str(source_playlist) != str(playlist_db_id):
                continue
            conn.execute(
                tasks.update()
                .where(tasks.c.id == task["id"])
                .values(
                    status=TaskStatus.RESOLVED,
                    resolved_at=sa.func.now(),
                    data=data
                    | {
                        "auto_resolved_by": "ingest_replacement",
                        "resolved_song_id": song_id,
                        "replacement_video_id": replacement,
                    },
                )
            )
            logger.info(f"Resolved dropped-video task #{task['id']} with replacement {replacement}")

    def _create_task(
        self,
        task_type: TaskType,
        title: str,
        data: dict[str, Any],
        conn: Connection,
        *,
        related_song_id: int | None = None,
        related_video_id: int | None = None,
    ) -> None:
        """Upsert task context using the same identity as the partial unique indexes."""
        dedup_filter = None
        if task_type == TaskType.DROPPED_VIDEO and related_video_id is not None:
            source_playlist_id = data.get("source_playlist_db_id") or data.get("playlist_db_id")
            dedup_filter = sa.and_(
                tasks.c.task_type == task_type,
                tasks.c.related_video_id == related_video_id,
                tasks.c.status == TaskStatus.OPEN,
                sa.cast(
                    sa.func.coalesce(
                        tasks.c.data["source_playlist_db_id"].as_string(),
                        tasks.c.data["playlist_db_id"].as_string(),
                        "",
                    ),
                    sa.Text,
                )
                == (str(source_playlist_id) if source_playlist_id is not None else ""),
            )
        elif related_song_id is not None:
            dedup_filter = sa.and_(
                tasks.c.task_type == task_type,
                tasks.c.related_song_id == related_song_id,
                tasks.c.status == TaskStatus.OPEN,
            )
        elif related_video_id is not None:
            dedup_filter = sa.and_(
                tasks.c.task_type == task_type,
                tasks.c.related_video_id == related_video_id,
                tasks.c.status == TaskStatus.OPEN,
            )
        inserted = conn.execute(
            pg_insert(tasks)
            .values(
                task_type=task_type,
                title=title,
                data=data,
                related_song_id=related_song_id,
                related_video_id=related_video_id,
                auto_created_by="ingest_pipeline",
            )
            .on_conflict_do_nothing()
            .returning(tasks.c.id)
        ).scalar_one_or_none()
        if inserted is None and dedup_filter is not None:
            existing = (
                conn.execute(
                    sa.select(tasks.c.id, tasks.c.data).where(dedup_filter).with_for_update()
                )
                .mappings()
                .one_or_none()
            )
            if existing is not None:
                # Preserve association IDs recorded by sync when refreshing an ingestion task.
                conn.execute(
                    tasks.update()
                    .where(tasks.c.id == existing["id"])
                    .values(title=title, data=dict(existing["data"] or {}) | data)
                )

    def _create_ingest_failed_task(self, item: PlaylistItem) -> None:
        """Create an INGEST_FAILED task outside a transaction (best-effort)."""
        try:
            with self._engine.begin() as conn:
                row = conn.execute(
                    sa.select(youtube_videos.c.id).where(youtube_videos.c.video_id == item.video_id)
                ).one_or_none()
                yt_video_db_id = row[0] if row else None
                self._create_task(
                    TaskType.INGEST_FAILED,
                    f"Exception during ingest: {item.title!r}",
                    {"video_id": item.video_id, "title": item.title},
                    conn,
                    related_video_id=yt_video_db_id,
                )
        except Exception:
            logger.exception("Could not create INGEST_FAILED task for %s", item.video_id)
