"""Exercise description credits, task transitions, and refresh without external I/O."""

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest
import sqlalchemy as sa
from click.testing import CliRunner

from lotad.cli.tasks import _wizards, recover_lyricists
from lotad.cli.tasks._group import tasks as tasks_cli
from lotad.db import models as m
from lotad.ingestion.credit_parser import parse_lyricist_credits
from lotad.ingestion.lyricist_recovery import recover_lyricist
from lotad.ingestion.mappers import map_song_to_db
from lotad.ingestion.pipeline import IngestPipeline
from lotad.ingestion.touhoudb_models import ArtistForSong, ArtistSummary, SongDetail
from lotad.ingestion.youtube_client import PlaylistItem
from lotad.sync.stub_retry import replace_stub_with_song
from lotad.sync.touhoudb_ingest import apply_touhoudb_detail, make_task_creator
from lotad.tasks import manager


@pytest.mark.parametrize(
    ("line", "name"),
    [
        ("•Lyrics: CrossGear", "CrossGear"),
        ("♬♪♫ ミ Lyrics： Blue E", "Blue E"),
        ("LYRICIST: Stack", "Stack"),
        ("Lyric by Blue E / Arranged by SHU x GUCCI", "Blue E"),
        ("Arrange/Lyric：甘夏れもん", "甘夏れもん"),
        ("♬♪♫ ミ Arrangement／Remix／Lyrics： CleanTears", "CleanTears"),
        ("作詞: Stack", "Stack"),
        ("✪ 作詞 / Lyrics: Stack", "Stack"),
        ("歌・作詞 / にしじままい", "にしじままい"),
        ("lyrics&music: 水音やむ [ https://example.com ]", "水音やむ"),
        ("Arranger: Linjin ／ Singer: Nana ／ Lyricist: Nana", "Nana"),
        ("Lyrics: Stack & Blue E", "Stack & Blue E"),
    ],
)
def test_explicit_credit_labels(line, name):
    [credit] = parse_lyricist_credits(line)
    assert credit.name == name
    assert credit.source_line == line
    assert credit.explicit_author


@pytest.mark.parametrize(
    "description",
    [
        "Lyrics:\nWe sing in the night",
        "English Lyrics: Stack",
        "Kanji Lyrics: Stack",
        "Lyrics translation: Stack",
        "Lyrics: https://example.com",
        "Lyrics: unknown",
        "Thanks to the lyricist: Stack",
        "This verse has lyrics: Stack",
    ],
)
def test_lyrics_bodies_translation_credits_and_prose_are_not_author_credits(description):
    assert parse_lyricist_credits(description) == []


def test_kashi_remains_a_suggestion():
    [credit] = parse_lyricist_credits("歌詞：Stack")
    assert credit.name == "Stack"
    assert not credit.explicit_author


@pytest.fixture
def lyric_db():
    schema = sa.MetaData()
    for table in m.metadata.sorted_tables:
        copy = table.to_metadata(schema)
        for col in copy.c:
            if isinstance(col.type, sa.ARRAY):
                col.type = sa.JSON()
    engine = sa.create_engine("sqlite://")
    with engine.begin() as conn:
        conn.exec_driver_sql("PRAGMA foreign_keys=ON")
        schema.create_all(conn)
        conn.execute(
            m.artists.insert(),
            [
                {"id": 1, "name": "Stack", "artist_type": "INDIVIDUAL", "name_romanized": None},
                {"id": 2, "name": "Blue E", "artist_type": "INDIVIDUAL", "name_romanized": None},
                {"id": 3, "name": "隣人", "artist_type": "INDIVIDUAL", "name_romanized": "Linjin"},
            ],
        )
        conn.execute(m.songs.insert().values(id=1, title="Song", touhoudb_id=1001, has_lyrics=True))
        conn.execute(
            m.playlists.insert().values(
                id=1, name="Playlist", youtube_playlist_id="PL1", display_order=1
            )
        )
        conn.execute(
            m.youtube_videos.insert().values(
                id=1, video_id="video-one", description="Lyrics: Stack"
            )
        )
        conn.execute(
            m.playlist_songs.insert().values(
                id=1, song_id=1, playlist_id=1, youtube_video_id=1, source_type="INDIVIDUAL_VIDEO"
            )
        )
        conn.execute(
            m.tasks.insert().values(
                id=10,
                task_type="MISSING_LYRICIST",
                title="Missing lyricist",
                related_song_id=1,
                data={"song_id": 1, "keep": "existing evidence"},
            )
        )
    yield engine
    engine.dispose()


def _task(conn):
    return conn.execute(sa.select(m.tasks).where(m.tasks.c.id == 10)).mappings().one()


def _credits(conn):
    return (
        conn.execute(sa.select(m.song_artists).where(m.song_artists.c.role == "LYRICIST"))
        .mappings()
        .all()
    )


def _description(conn, description):
    conn.execute(
        m.youtube_videos.update().where(m.youtube_videos.c.id == 1).values(description=description)
    )


def _vocal_song():
    return SongDetail(
        id=1001,
        name="Song",
        artists=[
            ArtistForSong(
                artist=ArtistSummary(id=100, name="Singer", artistType="Vocalist"),
                effectiveRoles="Vocalist",
            )
        ],
    )


def test_preview_is_read_only_and_apply_is_idempotent(lyric_db):
    with lyric_db.begin() as conn:
        original = dict(_task(conn))
        result = recover_lyricist(conn, 1, apply=False)
        assert result.status == "recovered"
        assert _credits(conn) == []
        assert dict(_task(conn)) == original
        result = recover_lyricist(conn, 1)
        assert result.artist_ids == [1]
        [credit] = _credits(conn)
        assert credit["is_manual"]
        assert credit["provenance"]["evidence"][0]["source_line"] == "Lyrics: Stack"
        task = _task(conn)
        assert task["status"] == "RESOLVED"
        assert task["data"]["keep"] == "existing evidence"
        assert task["resolved_at"] is not None
        assert recover_lyricist(conn, 1).status == "already_credited"
        assert len(_credits(conn)) == 1
        assert conn.scalar(sa.select(sa.func.count()).select_from(m.tasks)) == 1


@pytest.mark.parametrize(
    ("description", "status"),
    [
        ("Lyrics: New Name", "unknown_artist"),
        ("歌詞: Stack", "ambiguous_label"),
        ("Lyrics: Stack & New Name", "unknown_artist"),
    ],
)
def test_incomplete_evidence_keeps_task_and_never_creates_artists(lyric_db, description, status):
    with lyric_db.begin() as conn:
        _description(conn, description)
        result = recover_lyricist(conn, 1)
        assert result.status == "needs_review"
        assert status in {c["match_status"] for c in result.candidates}
        assert _credits(conn) == []
        assert conn.scalar(sa.select(sa.func.count()).select_from(m.artists)) == 3
        assert _task(conn)["status"] == "OPEN"
        assert _task(conn)["data"]["lyricist_candidates"] == result.candidates


def test_duplicate_artist_names_are_ambiguous(lyric_db):
    with lyric_db.begin() as conn:
        conn.execute(m.artists.insert().values(id=4, name="ＳＴＡＣＫ", artist_type="INDIVIDUAL"))
        result = recover_lyricist(conn, 1)
        assert result.candidates[0]["match_status"] == "ambiguous"
        assert result.candidates[0]["artist_ids"] == [1, 4]
        assert _credits(conn) == []


@pytest.mark.parametrize(
    ("description", "ids"),
    [
        ("Lyrics: Stack & Blue E", [1, 2]),
        ("Lyrics： Ｌｉｎｊｉｎ", [3]),
    ],
)
def test_coauthors_and_exact_romanized_names(lyric_db, description, ids):
    with lyric_db.begin() as conn:
        _description(conn, description)
        assert recover_lyricist(conn, 1).artist_ids == ids
        assert sorted(c["artist_id"] for c in _credits(conn)) == ids


def test_exact_group_name_takes_precedence_over_splitting(lyric_db):
    with lyric_db.begin() as conn:
        conn.execute(m.artists.insert().values(id=4, name="Stack & Blue E", artist_type="UNIT"))
        _description(conn, "Lyrics: Stack & Blue E")
        assert recover_lyricist(conn, 1).artist_ids == [4]


@pytest.mark.parametrize("source_type", ["COMPOSITE_VIDEO", "INDIVIDUAL_VIDEO"])
def test_composite_and_shared_uploads_require_review(lyric_db, source_type):
    with lyric_db.begin() as conn:
        conn.execute(m.playlist_songs.update().values(source_type=source_type))
        if source_type == "INDIVIDUAL_VIDEO":
            conn.execute(m.songs.insert().values(id=2, title="Another track"))
            conn.execute(
                m.playlist_songs.insert().values(
                    song_id=2, playlist_id=1, youtube_video_id=1, source_type=source_type
                )
            )
        result = recover_lyricist(conn, 1)
        assert result.candidates[0]["match_status"] == "unclear_track"
        assert _credits(conn) == []


def test_conflicting_descriptions_are_not_combined_into_coauthors(lyric_db):
    with lyric_db.begin() as conn:
        conn.execute(
            m.youtube_videos.insert().values(
                id=2, video_id="video-two", description="Lyrics: Blue E"
            )
        )
        conn.execute(
            m.playlists.insert().values(
                id=2, name="Second", youtube_playlist_id="PL2", display_order=2
            )
        )
        conn.execute(
            m.playlist_songs.insert().values(
                song_id=1, playlist_id=2, youtube_video_id=2, source_type="INDIVIDUAL_VIDEO"
            )
        )
        result = recover_lyricist(conn, 1)
        assert {c["match_status"] for c in result.candidates} == {"conflicting_descriptions"}
        assert _task(conn)["status"] == "OPEN"
        assert _credits(conn) == []


def test_task_evidence_survives_idempotent_updates_and_description_changes(lyric_db):
    with lyric_db.begin() as conn:
        _description(conn, "Lyrics: Unknown Name")
        candidates = recover_lyricist(conn, 1).candidates
        manager.create_task_idempotent(
            conn, m.TaskType.MISSING_LYRICIST, "Refreshed", {"song_id": 1}, related_song_id=1
        )
        assert _task(conn)["data"]["lyricist_candidates"] == candidates
        _description(conn, "Lyrics: Different Unknown")
        recover_lyricist(conn, 1)
        assert _task(conn)["data"]["lyricist_evidence_history"] == candidates


@pytest.mark.asyncio
async def test_shared_ingestion_uses_incoming_description_before_playlist_link_exists(lyric_db):
    with lyric_db.begin() as conn:
        conn.execute(m.playlist_songs.delete())
        _description(conn, "")
        await apply_touhoudb_detail(
            _vocal_song(),
            conn,
            AsyncMock(),
            create_task=make_task_creator("test"),
            integrity_yt_video_id=1,
            integrity_item=PlaylistItem(
                video_id="video-one", title="Song", description="Lyrics: Stack"
            ),
        )
        assert _task(conn)["status"] == "RESOLVED"
        assert _credits(conn)[0]["artist_id"] == 1


@pytest.mark.asyncio
async def test_refresh_retains_local_credits_and_does_not_recreate_task(lyric_db):
    with lyric_db.begin() as conn:
        recover_lyricist(conn, 1)
        provenance = _credits(conn)[0]["provenance"]
        for _ in range(2):
            await apply_touhoudb_detail(
                _vocal_song(), conn, AsyncMock(), create_task=make_task_creator("refresh")
            )
        assert _credits(conn)[0]["provenance"] == provenance
        assert _task(conn)["status"] == "RESOLVED"
        assert conn.scalar(sa.select(sa.func.count()).select_from(m.tasks)) == 1


def test_manual_assignment_reuses_artist_and_survives_refresh(lyric_db):
    with lyric_db.begin() as conn:
        manager.resolve_missing_lyricist(conn, 10, song_id=1, lyricist_name="stack")
        assert conn.scalar(sa.select(sa.func.count()).select_from(m.artists)) == 3
        map_song_to_db(_vocal_song(), conn)
        [credit] = _credits(conn)
        assert credit["artist_id"] == 1 and credit["is_manual"]
        assert credit["provenance"] == {"source": "task_resolution", "task_id": 10}


def test_unknown_review_is_respected_until_evidence_changes(lyric_db):
    with lyric_db.begin() as conn:
        _description(conn, "")
        recover_lyricist(conn, 1)
        manager.resolve_missing_lyricist(conn, 10, song_id=1, lyricist_name=None)
        assert recover_lyricist(conn, 1).status == "accepted_unknown"
        _description(conn, "Lyrics: New Name")
        assert recover_lyricist(conn, 1).status == "needs_review"
        assert (
            conn.scalar(
                sa.select(sa.func.count()).select_from(m.tasks).where(m.tasks.c.status == "OPEN")
            )
            == 1
        )


def test_stub_promotion_preserves_credit_when_upstream_has_same_artist(lyric_db):
    with lyric_db.begin() as conn:
        conn.execute(m.songs.insert().values(id=2, title="Stub", touhoudb_id=None))
        conn.execute(
            m.song_artists.insert(),
            [
                {"song_id": 1, "artist_id": 1, "role": "LYRICIST"},
                {"song_id": 2, "artist_id": 1, "role": "LYRICIST"},
            ],
        )
        replace_stub_with_song(2, 1, conn)
        map_song_to_db(_vocal_song(), conn)
        [credit] = _credits(conn)
        assert credit["song_id"] == 1 and credit["is_manual"]


def test_reingestion_updates_stored_description(lyric_db):
    pipeline = object.__new__(IngestPipeline)
    with lyric_db.begin() as conn:
        pipeline._upsert_youtube_video(
            PlaylistItem(video_id="video-one", title="Song", description="Lyrics: Blue E"), conn
        )
        assert recover_lyricist(conn, 1).artist_ids == [2]


def test_unavailable_video_does_not_erase_stored_description(lyric_db):
    pipeline = object.__new__(IngestPipeline)
    with lyric_db.begin() as conn:
        pipeline._upsert_youtube_video(
            PlaylistItem(video_id="video-one", title="Private video", is_available=False), conn
        )
        assert conn.scalar(sa.select(m.youtube_videos.c.description)) == "Lyrics: Stack"


def test_cli_preview_then_apply(lyric_db, monkeypatch):
    monkeypatch.setattr(recover_lyricists, "get_engine", lambda: lyric_db)
    runner = CliRunner()
    preview = runner.invoke(tasks_cli, ["recover-lyricists", "--id", "10"])
    assert preview.exit_code == 0, preview.output
    with lyric_db.connect() as conn:
        assert _credits(conn) == [] and _task(conn)["status"] == "OPEN"
    applied = runner.invoke(tasks_cli, ["recover-lyricists", "--id", "10", "--apply"])
    assert applied.exit_code == 0, applied.output
    with lyric_db.connect() as conn:
        assert len(_credits(conn)) == 1 and _task(conn)["status"] == "RESOLVED"


def test_resolver_uses_shared_recovery_without_prompting_for_known_credit(lyric_db, monkeypatch):
    monkeypatch.setattr(_wizards, "get_engine", lambda: lyric_db)
    monkeypatch.setattr(_wizards.click, "prompt", lambda *a, **kw: pytest.fail("unexpected prompt"))
    with lyric_db.connect() as conn:
        context = manager.get_task_with_context(conn, 10)
    _wizards._resolve_missing_lyricist(10, context)
    with lyric_db.connect() as conn:
        assert _task(conn)["status"] == "RESOLVED"
