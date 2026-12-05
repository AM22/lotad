"""Preserve locally sourced artist credits through metadata refresh.

Revision ID: 0016
Revises: 0015
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "0016"
down_revision = "0015"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "song_artists",
        sa.Column("is_manual", sa.Boolean(), nullable=False, server_default=sa.false()),
    )
    op.add_column("song_artists", sa.Column("provenance", sa.JSON(), nullable=True))
    op.execute("""
        UPDATE song_artists SET is_manual = TRUE,
            provenance = json_build_object('source', 'local_stub')
        FROM songs
        WHERE songs.id = song_artists.song_id AND songs.touhoudb_id IS NULL
    """)
    # Older manual lyricist resolutions recorded the inserted artist on the task.
    op.execute("""
        UPDATE song_artists AS credit SET is_manual = TRUE,
            provenance = json_build_object('source', 'task_resolution', 'task_id', task.id)
        FROM tasks AS task
        WHERE task.task_type = 'MISSING_LYRICIST' AND task.status = 'RESOLVED'
            AND credit.song_id = task.related_song_id AND credit.role = 'LYRICIST'
            AND task.data->>'artist_id' = credit.artist_id::text
    """)


def downgrade() -> None:
    op.drop_column("song_artists", "provenance")
    op.drop_column("song_artists", "is_manual")
