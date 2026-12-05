"""Recover known lyricists from stored credits and retain unresolved task evidence."""

from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import sqlalchemy as sa
from sqlalchemy import Connection
from sqlalchemy.dialects.postgresql import insert as pg_insert

from lotad.db.models import (
    SongRole,
    TaskStatus,
    TaskType,
    artists,
    playlist_songs,
    song_artists,
    songs,
    tasks,
    youtube_videos,
)
from lotad.ingestion.credit_parser import normalize_artist_name, parse_lyricist_credits
from lotad.tasks import manager

ArtistLookup = dict[str, set[int]]
_PENDING = (TaskStatus.OPEN, TaskStatus.IN_PROGRESS)


def load_artist_lookup(conn: Connection) -> ArtistLookup:
    lookup: ArtistLookup = defaultdict(set)
    for row in conn.execute(sa.select(artists.c.id, artists.c.name, artists.c.name_romanized)):
        for name in (row.name, row.name_romanized):
            if name:
                lookup[normalize_artist_name(name)].add(row.id)
    return dict(lookup)


@dataclass
class LyricistRecovery:
    status: str
    candidates: list[dict[str, Any]] = field(default_factory=list)
    artist_ids: list[int] = field(default_factory=list)


def _description_candidates(
    conn: Connection,
    song_id: int,
    *,
    incoming_video_id: int | None,
    incoming_description: str | None,
    is_composite: bool,
    artist_lookup: ArtistLookup | None,
) -> list[dict[str, Any]]:
    associations = conn.execute(
        sa.select(playlist_songs.c.youtube_video_id, playlist_songs.c.source_type).where(
            playlist_songs.c.song_id == song_id, playlist_songs.c.removed_at.is_(None)
        )
    ).all()
    composite_by_video: dict[int, bool] = {}
    for vid, source_type in associations:
        if vid is not None:
            composite_by_video[vid] = (
                composite_by_video.get(vid, False) or source_type == "COMPOSITE_VIDEO"
            )
    if incoming_video_id is not None:
        composite_by_video[incoming_video_id] = (
            composite_by_video.get(incoming_video_id, False) or is_composite
        )
    # Even an incorrectly classified individual upload must not credit several songs.
    for vid in conn.execute(
        sa.select(playlist_songs.c.youtube_video_id).where(
            playlist_songs.c.youtube_video_id.in_(composite_by_video),
            playlist_songs.c.song_id != song_id,
            playlist_songs.c.removed_at.is_(None),
        )
    ).scalars():
        composite_by_video[vid] = True
    candidates: list[dict[str, Any]] = []
    for video in conn.execute(
        sa.select(youtube_videos)
        .where(youtube_videos.c.id.in_(composite_by_video))
        .order_by(youtube_videos.c.id)
    ).mappings():
        description = video["description"] or ""
        if video["id"] == incoming_video_id and incoming_description is not None:
            description = incoming_description
        parsed = parse_lyricist_credits(description)
        if parsed and artist_lookup is None:
            artist_lookup = load_artist_lookup(conn)
        for credit in parsed:
            lookup = artist_lookup or {}
            # Prefer an exact group name before interpreting punctuation as coauthors.
            names = (
                [credit.name]
                if normalize_artist_name(credit.name) in lookup
                else re.split(r"\s*[,、/&＆]\s*", credit.name)
            )
            for name in names:
                name = name.strip()
                if not name:
                    continue
                ids = sorted(lookup.get(normalize_artist_name(name), set()))
                status = (
                    "exact_match" if len(ids) == 1 else "ambiguous" if ids else "unknown_artist"
                )
                if composite_by_video[video["id"]]:
                    status = "unclear_track"
                elif not credit.explicit_author:
                    status = "ambiguous_label"
                candidate = {
                    "name": name,
                    "source_line": credit.source_line,
                    "video_id": video["video_id"],
                    "match_status": status,
                    "artist_ids": ids,
                }
                if candidate not in candidates:
                    candidates.append(candidate)
    by_video: dict[str, set[int]] = defaultdict(set)
    if candidates and all(c["match_status"] == "exact_match" for c in candidates):
        for candidate in candidates:
            by_video[candidate["video_id"]].update(candidate["artist_ids"])
        if len({frozenset(ids) for ids in by_video.values()}) > 1:
            for candidate in candidates:
                candidate["match_status"] = "conflicting_descriptions"
    return candidates


def recover_lyricist(
    conn: Connection,
    song_id: int,
    *,
    incoming_video_id: int | None = None,
    incoming_description: str | None = None,
    is_composite: bool = False,
    apply: bool = True,
    create_task: Callable[..., None] | None = None,
    artist_lookup: ArtistLookup | None = None,
) -> LyricistRecovery:
    """Preview or apply recovery. Only unique existing artists can be added automatically.

    The caller owns the transaction. Applying locks the song to serialize recovery;
    preview performs SELECTs only, including no task creation or evidence updates.
    """
    query = sa.select(songs).where(songs.c.id == song_id)
    song = conn.execute(query.with_for_update() if apply else query).mappings().one()
    credited = sorted(
        conn.execute(
            sa.select(song_artists.c.artist_id).where(
                song_artists.c.song_id == song_id, song_artists.c.role == SongRole.LYRICIST
            )
        ).scalars()
    )
    pending_query = sa.select(tasks).where(
        tasks.c.task_type == TaskType.MISSING_LYRICIST,
        tasks.c.related_song_id == song_id,
        tasks.c.status.in_(_PENDING),
    )
    pending = (
        conn.execute(pending_query.with_for_update() if apply else pending_query).mappings().all()
    )
    if credited:
        result = LyricistRecovery("already_credited", artist_ids=credited)
    elif not song["has_lyrics"]:
        result = LyricistRecovery("not_vocal")
    else:
        candidates = _description_candidates(
            conn,
            song_id,
            incoming_video_id=incoming_video_id,
            incoming_description=incoming_description,
            is_composite=is_composite,
            artist_lookup=artist_lookup,
        )
        exact = bool(candidates) and all(c["match_status"] == "exact_match" for c in candidates)
        result = LyricistRecovery(
            "recovered" if exact else "needs_review",
            candidates,
            sorted({i for c in candidates for i in c["artist_ids"]}) if exact else [],
        )
        # An explicit unknown/uncredited decision stands until the evidence changes.
        if not exact and not pending:
            decision = conn.execute(
                sa.select(tasks.c.data)
                .where(
                    tasks.c.task_type == TaskType.MISSING_LYRICIST,
                    tasks.c.related_song_id == song_id,
                    tasks.c.status == TaskStatus.RESOLVED,
                )
                .order_by(tasks.c.resolved_at.desc(), tasks.c.id.desc())
                .limit(1)
            ).scalar_one_or_none()
            if (
                decision is not None
                and decision.get("lyricist_review_decision") == "unknown"
                and decision.get("accepted_lyricist_candidates", []) == candidates
            ):
                result.status = "accepted_unknown"
    if not apply:
        return result

    if result.status == "recovered":
        for artist_id in result.artist_ids:
            evidence = [c for c in result.candidates if artist_id in c["artist_ids"]]
            conn.execute(
                pg_insert(song_artists)
                .values(
                    song_id=song_id,
                    artist_id=artist_id,
                    role=SongRole.LYRICIST,
                    is_manual=True,
                    provenance={"source": "description", "parser_version": 1, "evidence": evidence},
                )
                .on_conflict_do_nothing()
            )
        conn.execute(songs.update().where(songs.c.id == song_id).values(updated_at=sa.func.now()))

    for task in pending:
        data = dict(task["data"] or {})
        history = list(data.get("lyricist_evidence_history", []))
        for candidate in data.get("lyricist_candidates", []):
            if candidate not in result.candidates and candidate not in history:
                history.append(candidate)
        data.update(lyricist_candidates=result.candidates, lyricist_recovery_status=result.status)
        if history:
            data["lyricist_evidence_history"] = history
        values: dict[str, Any] = {"data": data}
        if result.status != "needs_review":
            data.update(lyricist_artist_ids=result.artist_ids, resolved_by="lyricist_recovery")
            values.update(status=TaskStatus.RESOLVED, resolved_at=datetime.now(UTC))
        conn.execute(tasks.update().where(tasks.c.id == task["id"]).values(**values))
    if result.status == "needs_review" and not pending:
        data = {
            "song_id": song_id,
            "lyricist_candidates": result.candidates,
            "lyricist_recovery_status": result.status,
        }
        title = f"Song {song_id} has lyrics but no lyricist credited"
        if create_task is not None:
            create_task(TaskType.MISSING_LYRICIST, title, data, conn, related_song_id=song_id)
        else:
            manager.create_task_idempotent(
                conn,
                TaskType.MISSING_LYRICIST,
                title,
                data,
                related_song_id=song_id,
                auto_created_by="lyricist_recovery",
            )
    return result
