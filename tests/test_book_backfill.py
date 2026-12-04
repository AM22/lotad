from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import pytest
import sqlalchemy as sa

from lotad.db.models import original_songs, works
from lotad.ingestion.book_backfill import find_book_originals, repair_book_works
from lotad.ingestion.mappers import match_work_for_song
from lotad.ingestion.touhoudb_models import (
    AlbumDetail,
    AlbumSummary,
    AlbumTrack,
    SongDetail,
    SongSummary,
)


@pytest.fixture
def engine():
    engine = sa.create_engine("sqlite://")
    works.create(engine)
    original_songs.create(engine)
    with engine.begin() as conn:
        conn.execute(
            works.insert(),
            [
                dict(
                    id=1,
                    name="Unknown Flower, Mesmerizing Journey",
                    short_name="UFMJ",
                    media_type="MUSIC_CD",
                    release_year=2008,
                    touhoudb_id=60,
                ),
                dict(
                    id=2,
                    name="Silent Sinner in Blue",
                    short_name="SSiB",
                    media_type="BOOK",
                    release_year=2007,
                    touhoudb_id=None,
                ),
                dict(
                    id=3,
                    name="Older game",
                    short_name="GAME",
                    media_type="GAME",
                    release_year=2000,
                    touhoudb_id=999,
                ),
            ],
        )
        conn.execute(
            original_songs.insert().values(
                id=10,
                touhoudb_id=959,
                name="Watatsuki theme",
                work_id=1,
                stage=5,
                is_boss=True,
                notes="reviewed",
            )
        )
    yield engine
    engine.dispose()


def test_book_repair_preview_never_writes_and_reports_missing_sources(engine):
    with engine.begin() as conn:
        before = conn.execute(sa.select(works)).all()
        report = repair_book_works(conn, {959: 72, 433: 30})
        assert conn.execute(sa.select(works)).all() == before
        assert conn.execute(sa.select(original_songs.c.work_id)).scalar_one() == 1
        assert report["missing_original_ids"] == [433]
        assert report["cleared_album_mappings"] == [{"work": "UFMJ", "album_id": 60}]
        assert report["original_work_changes"][0]["work"] == "SSiB"
        assert not report["applied"]


def test_book_repair_preserves_metadata_and_is_idempotent(engine):
    with engine.begin() as conn:
        repair_book_works(conn, {959: 72}, apply=True)
    with engine.begin() as conn:
        row = conn.execute(sa.select(original_songs)).mappings().one()
        assert (row["work_id"], row["stage"], row["is_boss"], row["notes"]) == (
            2,
            5,
            True,
            "reviewed",
        )
        assert (
            conn.execute(sa.select(works.c.touhoudb_id).where(works.c.id == 1)).scalar_one() is None
        )
        assert (
            conn.execute(
                sa.select(works.c.short_name).where(works.c.touhoudb_id == 60)
            ).scalar_one()
            == "SaBND"
        )
        report = repair_book_works(conn, {959: 72}, apply=True)
        assert (
            report["new_works"] == report["album_mappings"] == report["original_work_changes"] == []
        )


def test_book_repair_rolls_back_seed_and_original_changes(engine):
    with pytest.raises(RuntimeError), engine.begin() as conn:
        repair_book_works(conn, {959: 72}, apply=True)
        raise RuntimeError("cancel transaction")
    with engine.connect() as conn:
        assert conn.execute(sa.select(sa.func.count()).select_from(works)).scalar_one() == 3
        assert conn.execute(sa.select(original_songs.c.work_id)).scalar_one() == 1


def test_known_book_album_does_not_reuse_wrong_cd_mapping(engine):
    album = AlbumSummary(
        id=60, name="Strange and Bright Nature Deity", discType="EP", releaseDate={"year": 2008}
    )
    with engine.begin() as conn:
        assert match_work_for_song([album], conn) is None
        repair_book_works(conn, {}, apply=True)
        selected = match_work_for_song([album], conn)
        assert (
            conn.execute(sa.select(works.c.short_name).where(works.c.id == selected)).scalar_one()
            == "SaBND"
        )


def test_unknown_ep_does_not_match_unrelated_music_cd_by_year(engine):
    album = AlbumSummary(
        id=123456, name="完全に異なる書籍", discType="EP", releaseDate={"year": 2008}
    )
    with engine.connect() as conn:
        assert match_work_for_song([album], conn) is None


def test_known_album_match_prefers_earlier_release(engine):
    albums = [
        AlbumSummary(id=72, name="Book", releaseDate={"year": 2008}),
        AlbumSummary(id=999, name="Game", discType="Game", releaseDate={"year": 2000}),
    ]
    with engine.connect() as conn:
        assert match_work_for_song(albums, conn) == 3


async def test_find_book_originals_excludes_arrangements_and_older_game_sources():
    client = MagicMock()
    client.get_album = AsyncMock(
        return_value=AlbumDetail(
            id=72,
            name="Book",
            tracks=[
                AlbumTrack(song=SongSummary(id=959, name="Book original", songType="Original")),
                AlbumTrack(
                    song=SongSummary(id=500, name="Older game original", songType="Original")
                ),
                AlbumTrack(song=SongSummary(id=600, name="Arrangement", songType="Arrangement")),
            ],
        )
    )
    details = {
        959: SongDetail(
            id=959,
            name="Book original",
            albums=[AlbumSummary(id=72, name="Book", releaseDate={"year": 2008})],
        ),
        500: SongDetail(
            id=500,
            name="Older game original",
            albums=[
                AlbumSummary(id=999, name="Game", releaseDate={"year": 2000}),
                AlbumSummary(id=72, name="Book", releaseDate={"year": 2008}),
            ],
        ),
    }
    client.get_song = AsyncMock(side_effect=lambda sid: details[sid])
    assert await find_book_originals(client) == {959: 72}
    assert client.get_song.await_count == 2
