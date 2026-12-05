"""Select the newest available individual upload for each mapped song.

TouhouDB PV eligibility is checked against the live editable contract by the
CLI. Channel display names are not proof of ownership; candidates default to
Reprint, and the operator can explicitly choose Original during review.
"""

from __future__ import annotations

from dataclasses import dataclass

import sqlalchemy as sa
from sqlalchemy.engine import Connection

from lotad.db.models import (
    playlist_songs,
    songs,
    youtube_videos,
)


@dataclass(frozen=True)
class VideoLinkCandidate:
    """A local song/upload pair whose live eligibility still needs checking."""

    song_id: int
    touhoudb_id: int
    song_title: str
    video_id: str
    video_url: str
    channel_name: str | None
    channel_id: str | None
    video_title: str | None
    video_duration_seconds: int | None
    suggested_pv_type: str = "Reprint"


def find_candidates(
    conn: Connection,
    *,
    limit: int | None = None,
) -> list[VideoLinkCandidate]:
    """Return candidate songs, newest playlist additions first."""
    if limit is not None and limit < 1:
        raise ValueError("limit must be positive")
    # Rank eligible uploads so an unavailable recent upload cannot hide a live one.
    rn_subq = (
        sa.select(
            playlist_songs.c.song_id,
            playlist_songs.c.youtube_video_id,
            playlist_songs.c.added_at,
            sa.func.row_number()
            .over(
                partition_by=playlist_songs.c.song_id,
                order_by=(playlist_songs.c.added_at.desc(), playlist_songs.c.id.desc()),
            )
            .label("rn"),
        )
        .select_from(
            playlist_songs.join(
                youtube_videos, youtube_videos.c.id == playlist_songs.c.youtube_video_id
            )
        )
        .where(
            youtube_videos.c.is_available.is_(True),
            playlist_songs.c.removed_at.is_(None),
            playlist_songs.c.source_type == "INDIVIDUAL_VIDEO",
            playlist_songs.c.youtube_video_id.is_not(None),
        )
        .subquery()
    )

    stmt = (
        sa.select(
            songs.c.id.label("song_id"),
            songs.c.touhoudb_id,
            songs.c.title.label("song_title"),
            youtube_videos.c.video_id,
            youtube_videos.c.title.label("video_title"),
            youtube_videos.c.channel_id,
            youtube_videos.c.channel_name,
            youtube_videos.c.duration_seconds,
        )
        .select_from(
            songs.join(rn_subq, rn_subq.c.song_id == songs.c.id).join(
                youtube_videos, youtube_videos.c.id == rn_subq.c.youtube_video_id
            )
        )
        .where(
            songs.c.touhoudb_id.is_not(None),
            youtube_videos.c.is_available.is_(True),
            rn_subq.c.rn == 1,
        )
        .order_by(rn_subq.c.added_at.desc(), songs.c.id)
    )
    if limit is not None:
        stmt = stmt.limit(limit)

    rows = conn.execute(stmt).mappings().all()
    if not rows:
        return []

    out: list[VideoLinkCandidate] = []
    for r in rows:
        out.append(
            VideoLinkCandidate(
                song_id=r["song_id"],
                touhoudb_id=r["touhoudb_id"],
                song_title=r["song_title"],
                video_id=r["video_id"],
                video_url=f"https://youtu.be/{r['video_id']}",
                channel_name=r["channel_name"],
                channel_id=r["channel_id"],
                video_title=r["video_title"],
                video_duration_seconds=r["duration_seconds"],
            )
        )
    return out
