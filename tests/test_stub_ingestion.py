"""Stub insertion and rollback using an isolated database, without external calls."""

from __future__ import annotations

from datetime import date

import click
import pytest
import sqlalchemy as sa

from lotad.agents.shared_extraction import VideoClassification, VideoType
from lotad.cli.tasks import _actions
from lotad.db import models
from lotad.ingestion.mappers import (
    AmbiguousStubMetadataError,
    ingest_song_from_llm_classification,
)


@pytest.fixture
def engine():
    schema = sa.MetaData()
    for table in models.metadata.sorted_tables:
        copy = table.to_metadata(schema)
        for column in copy.c:
            if isinstance(column.type, sa.ARRAY):
                column.type = sa.JSON()
    engine = sa.create_engine("sqlite://")
    with engine.begin() as conn:
        conn.exec_driver_sql("PRAGMA foreign_keys=ON")
        schema.create_all(conn)
        conn.execute(
            models.playlists.insert().values(
                id=1,
                name="Test",
                youtube_playlist_id="PL1",
                display_order=1,
            )
        )
        conn.execute(models.youtube_videos.insert().values(id=1, video_id="abcdefghijk"))
        conn.execute(
            models.tasks.insert().values(
                id=1,
                task_type=models.TaskType.INGEST_FAILED,
                title="Unmatched",
                related_video_id=1,
                data={"playlist_db_id": 1},
            )
        )
    yield engine
    engine.dispose()


def classification(**changes):
    return VideoClassification.model_validate(
        {
            "video_type": VideoType.SINGLE_SONG,
            "song_title": "New recording",
            "arranger_names": ["Creator"],
            "original_song_names": [],
            **changes,
        }
    )


@pytest.mark.parametrize("original", ["Target", "Missing title"])
def test_missing_aliases_do_not_match_unrelated_originals(engine, original):
    with engine.begin() as conn:
        conn.execute(
            models.original_songs.insert(),
            [
                {"id": 1, "name": "Unrelated", "name_romanized": None},
                {"id": 2, "name": "Another", "name_romanized": ""},
                {"id": 3, "name": "Theme", "name_romanized": "Prefix ~ Target"},
            ],
        )
        song = ingest_song_from_llm_classification(
            classification(original_song_names=[original]),
            1,
            1,
            conn,
        )
        links = (
            conn.execute(
                sa.select(models.song_originals).where(
                    models.song_originals.c.song_id == song,
                )
            )
            .mappings()
            .all()
        )
        assert [row["original_song_id"] for row in links] == ([3] if original == "Target" else [])
        assert all(row["is_manual"] for row in links)


@pytest.mark.parametrize("name", ["Theme%One", "Theme_One"])
def test_original_punctuation_is_literal_and_exact_matches_win(engine, name):
    with engine.begin() as conn:
        conn.execute(
            models.original_songs.insert(),
            [
                {"id": 1, "name": name},
                {"id": 2, "name": "ThemeXOne"},
                {"id": 3, "name": name + " Extended"},
            ],
        )
        song = ingest_song_from_llm_classification(
            classification(original_song_names=[name]),
            1,
            1,
            conn,
        )
        assert conn.execute(
            sa.select(models.song_originals.c.original_song_id).where(
                models.song_originals.c.song_id == song,
            )
        ).scalars().all() == [1]


@pytest.mark.parametrize("names", [["Theme", "Theme"], ["Theme One", "Theme Two"]])
async def test_ambiguous_original_leaves_task_open_without_partial_inserts(
    engine, monkeypatch, names
):
    with engine.begin() as conn:
        conn.execute(models.original_songs.insert(), [{"name": name} for name in names])
    monkeypatch.setattr(_actions, "get_engine", lambda: engine)
    with pytest.raises(click.ClickException, match="Original credit.*matches multiple entries"):
        await _actions._do_ingest_stub(
            1,
            {"playlist_db_id": 1},
            {"video_id": "abcdefghijk"},
            classification(original_song_names=["Theme"]).model_dump(mode="json"),
        )
    with engine.connect() as conn:
        assert conn.execute(sa.select(sa.func.count()).select_from(models.songs)).scalar_one() == 0
        assert (
            conn.execute(sa.select(sa.func.count()).select_from(models.artists)).scalar_one() == 0
        )
        assert conn.execute(sa.select(models.tasks.c.status)).scalar_one() == models.TaskStatus.OPEN


def test_ambiguous_album_does_not_select_an_arbitrary_entry(engine):
    with engine.begin() as conn:
        conn.execute(models.albums.insert(), [{"title": "Release"}, {"title": "Release"}])
        with pytest.raises(AmbiguousStubMetadataError, match="Album title"):
            ingest_song_from_llm_classification(classification(album_title="Release"), 1, 1, conn)
        assert conn.execute(sa.select(sa.func.count()).select_from(models.songs)).scalar_one() == 0


async def test_failed_final_write_rolls_back_stub_artists_and_resolution(engine, monkeypatch):
    monkeypatch.setattr(_actions, "get_engine", lambda: engine)

    def reject_playlist_insert(conn, cursor, statement, parameters, context, executemany):
        if statement.startswith("INSERT INTO playlist_songs"):
            raise RuntimeError("Simulated final write failure")

    sa.event.listen(engine, "before_cursor_execute", reject_playlist_insert)
    try:
        with pytest.raises(RuntimeError, match="Simulated final write failure"):
            await _actions._do_ingest_stub(
                1,
                {"playlist_db_id": 1},
                {"video_id": "abcdefghijk"},
                classification().model_dump(mode="json"),
            )
    finally:
        sa.event.remove(engine, "before_cursor_execute", reject_playlist_insert)
    with engine.connect() as conn:
        for table in (models.songs, models.artists, models.song_artists, models.playlist_songs):
            assert conn.execute(sa.select(sa.func.count()).select_from(table)).scalar_one() == 0
        assert conn.execute(sa.select(models.tasks.c.status)).scalar_one() == models.TaskStatus.OPEN


@pytest.mark.parametrize(
    "release_date,expected",
    [("2019-12-11", date(2019, 12, 11)), (None, None), ("2019", None), ("2019-12", None)],
)
def test_stub_saves_supplied_release_date_without_inventing_precision(
    engine, release_date, expected
):
    with engine.begin() as conn:
        song_id = ingest_song_from_llm_classification(
            classification(release_date=release_date), 1, 1, conn
        )
        song = conn.execute(sa.select(models.songs)).mappings().one()
        assert song["publish_date"] == expected
        assert conn.execute(sa.select(models.playlist_songs.c.song_id)).scalar_one() == song_id
