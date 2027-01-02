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
    StubLinkResult,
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


async def test_failed_final_write_rolls_back_stub_artists_and_resolution(
    engine, monkeypatch, capsys
):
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
    assert "Originals:" not in capsys.readouterr().out
    with engine.connect() as conn:
        for table in (models.songs, models.artists, models.song_artists, models.playlist_songs):
            assert conn.execute(sa.select(sa.func.count()).select_from(table)).scalar_one() == 0
        assert conn.execute(sa.select(models.tasks.c.status)).scalar_one() == models.TaskStatus.OPEN
        assert "stub_ingestion" not in conn.execute(sa.select(models.tasks.c.data)).scalar_one()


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


@pytest.mark.parametrize(
    "supplied,stored",
    [
        ("永夜抄 ～ Eastern Night", "永夜抄　～ Eastern Night"),
        ("シンデレラケージ 〜 Kagome-Kagome", "シンデレラケージ　～ Kagome-Kagome"),
        ("人形裁判～人の形弄びし少女", "人形裁判　～ 人の形弄びし少女"),
        ("U.N.オーエンは彼女なのか?", "U.N.オーエンは彼女なのか？"),
        ("Maple Dream…", "Maple Dream..."),
    ],
)
def test_original_typography_is_normalized_without_changing_supplied_name(engine, supplied, stored):
    results: list[StubLinkResult] = []
    with engine.begin() as conn:
        conn.execute(models.original_songs.insert().values(id=10, name=stored))
        song_id = ingest_song_from_llm_classification(
            classification(original_song_names=[supplied]), 1, 1, conn, link_results=results
        )
        assert conn.execute(sa.select(models.song_originals.c.original_song_id)).scalar_one() == 10
        assert next(r for r in results if r.entity_type == "original") == StubLinkResult(
            "original", supplied, "linked", 10, stored
        )
        assert conn.execute(sa.select(models.songs.c.id)).scalar_one() == song_id


def test_normalized_complete_title_beats_different_theme_named_by_its_subtitle(engine):
    with engine.begin() as conn:
        conn.execute(
            models.original_songs.insert(),
            [
                {"id": 10, "name": "ボーダーオブライフ", "name_romanized": "Border of Life"},
                {
                    "id": 11,
                    "name": "幽雅に咲かせ、墨染の桜　～ Border of Life",
                    "name_romanized": None,
                },
            ],
        )
        ingest_song_from_llm_classification(
            classification(original_song_names=["幽雅に咲かせ、墨染の桜 ～ Border of Life"]),
            1,
            1,
            conn,
        )
        assert conn.execute(sa.select(models.song_originals.c.original_song_id)).scalar_one() == 11


def test_normalized_alias_collision_still_requires_review(engine):
    with engine.begin() as conn:
        conn.execute(
            models.original_songs.insert(),
            [
                {"name": "Theme　～ Subtitle"},
                {"name": "Theme ~ Subtitle"},
            ],
        )
        with pytest.raises(AmbiguousStubMetadataError):
            ingest_song_from_llm_classification(
                classification(original_song_names=["Theme〜Subtitle"]), 1, 1, conn
            )
        assert conn.execute(sa.select(sa.func.count()).select_from(models.songs)).scalar_one() == 0


@pytest.mark.parametrize("album_exists", [False, True])
async def test_stub_reports_actual_links_and_persists_approved_fields(
    engine, monkeypatch, capsys, album_exists
):
    monkeypatch.setattr(_actions, "get_engine", lambda: engine)

    # The production JSONB merge uses PostgreSQL's || operator; emulate it for SQLite.
    def merge_data(conn, task_id, extra_data):
        old = conn.execute(
            sa.select(models.tasks.c.data).where(models.tasks.c.id == task_id)
        ).scalar_one()
        conn.execute(
            models.tasks.update().where(models.tasks.c.id == task_id).values(data=old | extra_data)
        )

    monkeypatch.setattr(_actions.manager, "merge_task_data", merge_data)
    with engine.begin() as conn:
        conn.execute(models.original_songs.insert().values(id=10, name="Known source"))
        conn.execute(
            models.artists.insert().values(id=20, name="Existing", artist_type="INDIVIDUAL")
        )
        if album_exists:
            conn.execute(models.albums.insert().values(id=30, title="Release"))
    approved = classification(
        song_title="Edited title",
        original_song_names=["Known source", "[bold]Missing source[/bold]"],
        arranger_names=["Existing", "New artist"],
        album_title="Release",
    ).model_dump(mode="json")
    await _actions._do_ingest_stub(1, {"playlist_db_id": 1}, {"video_id": "abcdefghijk"}, approved)
    output = capsys.readouterr().out
    assert "Originals: 1/2 supplied names linked" in output
    assert "Missing source[/bold]' not found" in output
    assert "created local artist" in output
    assert "#20 Existing" in output
    assert ("Album 'Release' → #30" if album_exists else "Album 'Release' not found") in output
    with engine.connect() as conn:
        task = conn.execute(sa.select(models.tasks)).mappings().one()
        assert task["status"] == models.TaskStatus.RESOLVED
        report = task["data"]["stub_ingestion"]
        assert report["classification"] == approved
        assert "llm_classification" not in task["data"]
        assert [r["status"] for r in report["links"] if r["entity_type"] == "artist"] == [
            "linked",
            "created",
        ]
        assert [r["status"] for r in report["links"] if r["entity_type"] == "original"] == [
            "linked",
            "not_found",
        ]
        assert (
            conn.execute(sa.select(sa.func.count()).select_from(models.song_originals)).scalar_one()
            == 1
        )

    from lotad.cli.tasks.show import _render_ingest_failed_section

    lines = []
    _render_ingest_failed_section(lines, task["data"], None, task, 1)
    assert "Stub links at approval" in "\n".join(lines)
    assert "Originals: 1/2 supplied names linked" in "\n".join(lines)


def test_arrangement_without_source_names_is_visible():
    from lotad.cli.tasks._stub_report import stub_link_lines

    report = {"classification": {"is_original_composition": False}, "links": []}
    assert any("No original-song names supplied" in line for line in stub_link_lines(report))
    report["classification"]["is_original_composition"] = True
    assert not any(line.startswith("!") for line in stub_link_lines(report))
