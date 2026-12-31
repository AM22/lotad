"""Keep explicit song ratings ahead of ratings inherited from composite uploads."""

from __future__ import annotations

from datetime import UTC, datetime

import sqlalchemy as sa
from sqlalchemy import Connection

from lotad.db.models import SourceType, TaskStatus, TaskType, playlist_songs, tasks


def retire_composite_playlist_links(conn: Connection, song_id: int) -> None:
    """Retire composite associations once a standalone association exists.

    Call after inserting/updating a standalone association, or when skipping a
    composite import because a standalone association already exists. History
    and any conflicts between standalone uploads are preserved.
    """
    active = (
        conn.execute(
            sa.select(playlist_songs)
            .where(playlist_songs.c.song_id == song_id, playlist_songs.c.removed_at.is_(None))
            .order_by(playlist_songs.c.id)
            .with_for_update()
        )
        .mappings()
        .all()
    )
    individuals = [row for row in active if row["source_type"] == SourceType.INDIVIDUAL_VIDEO]
    composites = [row for row in active if row["source_type"] == SourceType.COMPOSITE_VIDEO]
    if not individuals:
        return

    retired_ids = [row["id"] for row in composites]
    now = datetime.now(UTC)
    if retired_ids:
        conn.execute(
            playlist_songs.update()
            .where(playlist_songs.c.id.in_(retired_ids))
            .values(removed_at=now)
        )

    # Retiring the inherited ratings can resolve an old mixed-source conflict.
    remaining = {row["playlist_id"]: row for row in individuals}
    open_tasks = (
        conn.execute(
            sa.select(tasks)
            .where(
                tasks.c.related_song_id == song_id,
                tasks.c.task_type == TaskType.DEDUPLICATE_SONGS,
                tasks.c.status == TaskStatus.OPEN,
            )
            .with_for_update()
        )
        .mappings()
        .all()
    )
    for task in open_tasks:
        data = dict(task["data"] or {})
        if retired_ids:
            data["retired_playlist_song_ids"] = retired_ids
        if len(remaining) == 1:
            conn.execute(
                tasks.update()
                .where(tasks.c.id == task["id"])
                .values(
                    status=TaskStatus.RESOLVED,
                    resolved_at=now,
                    data=data | {"auto_resolved_by": "individual_video_precedence"},
                )
            )
        else:
            # Keep genuine standalone conflicts reviewable with current associations.
            old_pid = data.get("existing_playlist_id")
            new_pid = data.get("new_playlist_id")
            if (
                not retired_ids
                and old_pid in remaining
                and new_pid in remaining
                and old_pid != new_pid
            ):
                continue
            if old_pid not in remaining or new_pid not in remaining or old_pid == new_pid:
                old_pid, new_pid = list(remaining)[:2]
            conn.execute(
                tasks.update()
                .where(tasks.c.id == task["id"])
                .values(
                    data=data
                    | {
                        "existing_playlist_id": old_pid,
                        "existing_source_type": SourceType.INDIVIDUAL_VIDEO.value,
                        "new_playlist_id": new_pid,
                        "new_source_type": SourceType.INDIVIDUAL_VIDEO.value,
                    }
                )
            )
