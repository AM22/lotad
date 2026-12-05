from __future__ import annotations

import pytest
import sqlalchemy as sa

from lotad.db.models import original_songs, works
from lotad.db.seeds.works import BOOKS, seed_rows
from lotad.ingestion.mappers import match_work_for_song
from lotad.ingestion.touhoudb_models import AlbumSummary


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


def test_known_book_album_does_not_reuse_wrong_cd_mapping(engine):
    album = AlbumSummary(
        id=60, name="Strange and Bright Nature Deity", discType="EP", releaseDate={"year": 2008}
    )
    with engine.begin() as conn:
        assert match_work_for_song([album], conn) is None
        seed_rows(conn, BOOKS)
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


def test_seed_books_repairs_stale_album_identity_without_touching_songs(engine):
    with engine.begin() as conn:
        original = conn.execute(sa.select(original_songs)).mappings().one()
        seed_rows(conn, BOOKS)
        assert conn.execute(sa.select(original_songs)).mappings().one() == original
        assert (
            conn.execute(sa.select(works.c.touhoudb_id).where(works.c.id == 1)).scalar_one() is None
        )
        assert (
            conn.execute(
                sa.select(works.c.short_name).where(works.c.touhoudb_id == 60)
            ).scalar_one()
            == "SaBND"
        )
        assert seed_rows(conn, BOOKS) == (0, 0)


@pytest.mark.parametrize("disc_type", ["EP", "Single"])
def test_new_book_matches_title_without_known_album_id(engine, disc_type):
    album = AlbumSummary(
        id=123456,
        name="東方儚月抄 ～ Silent Sinner in Blue. 特装版 Music Track",
        discType=disc_type,
        releaseDate={"year": 2008},
    )
    with engine.begin() as conn:
        assert match_work_for_song([album], conn) == 2
        assert (
            conn.execute(sa.select(works.c.touhoudb_id).where(works.c.id == 2)).scalar_one()
            == 123456
        )


def test_new_book_can_match_alternate_album_name(engine):
    album = AlbumSummary(
        id=123456,
        name="東方儚月抄",
        additionalNames="Silent Sinner in Blue",
        discType="EP",
        releaseDate={"year": 2008},
    )
    with engine.begin() as conn:
        assert match_work_for_song([album], conn) == 2


def test_unrelated_ep_does_not_match_book_by_year_alone(engine):
    album = AlbumSummary(
        id=123456, name="完全に異なる書籍", discType="EP", releaseDate={"year": 2007}
    )
    with engine.connect() as conn:
        assert match_work_for_song([album], conn) is None
        assert (
            conn.execute(sa.select(works.c.touhoudb_id).where(works.c.id == 2)).scalar_one() is None
        )


@pytest.mark.parametrize("other_year,expected", [(2008, 4), (2007, None)])
def test_ep_year_breaks_equal_title_ties_only(engine, other_year, expected):
    with engine.begin() as conn:
        conn.execute(
            works.insert().values(
                id=4,
                name="Silent Sinner in Blue",
                short_name="SSiB2",
                media_type="BOOK",
                release_year=other_year,
            )
        )
        album = AlbumSummary(
            id=123456, name="Silent Sinner in Blue", discType="EP", releaseDate={"year": 2008}
        )
        assert match_work_for_song([album], conn) == expected
        if expected is None:
            assert conn.execute(
                sa.select(works.c.touhoudb_id).where(works.c.id.in_([2, 4]))
            ).scalars().all() == [None, None]


def test_ep_prefers_specific_title_over_series_name(engine):
    with engine.begin() as conn:
        conn.execute(
            works.insert().values(
                id=4,
                name="Silent Sinner in Blue Volume 2",
                short_name="SSiB2",
                media_type="BOOK",
                release_year=2008,
            )
        )
        album = AlbumSummary(
            id=123456,
            name="東方儚月抄 ～ Silent Sinner in Blue Volume 2",
            discType="EP",
            releaseDate={"year": 2008},
        )
        assert match_work_for_song([album], conn) == 4


def test_new_ep_still_matches_a_music_cd_by_title(engine):
    album = AlbumSummary(
        id=123456,
        name="Unknown Flower, Mesmerizing Journey",
        discType="EP",
        releaseDate={"year": 2008},
    )
    with engine.begin() as conn:
        conn.execute(works.update().where(works.c.id == 1).values(touhoudb_id=None))
        assert match_work_for_song([album], conn) == 1
