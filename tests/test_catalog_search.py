"""Search variants broaden retrieval without rewriting recording identities."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

from lotad.agents.catalog_search import circle_search_name, title_match_rank, title_search_names
from lotad.agents.openai_extractor import OpenAIExtractor
from lotad.agents.shared_contracts import Decision, Extraction, validate_selection
from lotad.config import Settings
from lotad.ingestion.touhoudb_models import AlbumDetail, SongDetail


@pytest.mark.parametrize(
    "name,expected",
    [
        ("BURNIN’ BLOOD", ["BURNIN BLOOD"]),
        ("唐傘神霊怪談物語 feat. ｙｔｒ", ["唐傘神霊怪談物語 feat ytr", "唐傘神霊怪談物語"]),
        ("華人小娘 feat.ytr", ["華人小娘 feat ytr", "華人小娘"]),
        ("Song ft.Singer", ["Song ft Singer", "Song"]),
        ("Song featuring Singer", ["Song featuring Singer", "Song"]),
        ("Song (FEAT.Singer)", ["Song FEAT Singer", "Song"]),
        ("Song featureless", ["Song featureless"]),
        ("Song ftIsland", ["Song ftIsland"]),
        ("Song feat.", ["Song feat"]),
        ("StibNight ft. 花隈千冬", ["StibNight ft 花隈千冬", "StibNight"]),
        ("Song (feat. Singer)", ["Song feat Singer", "Song"]),
        ("回転(FN2 Remix ver)", ["回転 FN2 Remix ver", "回転 FN2", "回転"]),
        ("サイアノタイプ (CYANOTYPE)", ["サイアノタイプ CYANOTYPE", "サイアノタイプ"]),
        ("Song [Instrumental]", ["Song Instrumental", "Song"]),
        (
            "TOHO EUROBEAT EX2 〜GOD SONGS GOD SINGS〜",
            ["TOHO EUROBEAT EX2 GOD SONGS GOD SINGS", "TOHO EUROBEAT EX2"],
        ),
        (
            "TOHO EUROBEAT EX2 ～GOD SONGS GOD SINGS～",
            ["TOHO EUROBEAT EX2 GOD SONGS GOD SINGS", "TOHO EUROBEAT EX2"],
        ),
        ("ハートフェルト・ユニバース", ["ハートフェルト ユニバース", "ハートフェルトユニバース"]),
        ("ハートフェルト ユニバース", ["ハートフェルト ユニバース", "ハートフェルトユニバース"]),
        ("ﾊｰﾄﾌｪﾙﾄ･ﾕﾆﾊﾞｰｽ", ["ハートフェルト ユニバース", "ハートフェルトユニバース"]),
        ("Black Out", ["Black Out"]),
        ("曲名 Version 2", ["曲名 Version 2"]),
        (
            "ハートフェルト・ユニバース (FN2 Remix)",
            [
                "ハートフェルト ユニバース FN2 Remix",
                "ハートフェルトユニバース FN2 Remix",
                "ハートフェルト ユニバース FN2",
            ],
        ),
        ("H E A D L E S S", ["HEADLESS"]),
        ("The (Other) Song", ["The Other Song", "The Song"]),
        ("(Only Name)", ["Only Name"]),
        ("Featureless", ["Featureless"]),
        ("!!!", []),
        ("", []),
    ],
)
def test_bounded_title_queries(name, expected):
    assert title_search_names(name) == expected


def test_circle_helper_keeps_existing_lookup_policy():
    assert circle_search_name("暁Records (Akatsuki Records)") == "暁Records"
    assert circle_search_name("Circle (日本語)") == "Circle (日本語)"
    assert circle_search_name("(Only Name)") == "(Only Name)"


@pytest.fixture
def tdb():
    return SimpleNamespace(
        search_songs=AsyncMock(return_value=[]),
        search_albums=AsyncMock(return_value=[]),
        search_artists=AsyncMock(return_value=[]),
        get_album=AsyncMock(),
        get_song=AsyncMock(),
    )


@pytest.fixture
def extractor(tdb):
    settings = Settings(_env_file=None, database_url="sqlite://", youtube_api_key="test")
    result = OpenAIExtractor(settings, tdb)
    result._artist_filters = AsyncMock(return_value=[])
    return result


def extracted(**changes):
    return Extraction(
        **dict({"video_type": "single_song", "confidence_in_classification": "HIGH"}, **changes)
    )


@pytest.mark.parametrize("entity", ["song", "album"])
async def test_fallback_runs_after_irrelevant_results_and_preserves_metadata(
    extractor, tdb, entity
):
    title = "Title feat.Singer"
    model = SongDetail if entity == "song" else AlbumDetail
    search = tdb.search_songs if entity == "song" else tdb.search_albums
    search.side_effect = [[model(id=1, name="Other remix")], [model(id=2, name="Title")]]
    values = {"song_title": title} if entity == "song" else {"album_title": title}
    source = extracted(**values)
    before = source.model_dump()
    candidates, _, trace = await extractor._candidates(source, None)
    assert {c.id for c in candidates} == {1, 2}
    assert [call.args[0] for call in search.await_args_list] == ["Title feat Singer", "Title"]
    assert [s["variant"] for s in trace] == [0, 1]
    assert source.model_dump() == before


async def test_full_title_match_does_not_run_broad_fallback(extractor, tdb):
    tdb.search_songs.return_value = [SongDetail(id=1, name="回転 (FN2 Remix ver)")]
    await extractor._candidates(extracted(song_title="回転(FN2 Remix ver)"), None)
    tdb.search_songs.assert_awaited_once_with("回転 FN2 Remix ver", artist_id=None, max_results=5)


async def test_empty_searches_have_bounded_variants_and_keep_artist_fallbacks(extractor, tdb):
    extractor._artist_filters.return_value = [92, 1087, 273]
    await extractor._candidates(extracted(song_title="回転(FN2 Remix ver)"), None)
    assert tdb.search_songs.await_count == 12
    for offset, query in enumerate(["回転 FN2 Remix ver", "回転 FN2", "回転"]):
        calls = tdb.search_songs.await_args_list[offset * 4 : (offset + 1) * 4]
        assert all(call.args == (query,) for call in calls)
        assert [call.kwargs["artist_id"] for call in calls] == [92, 1087, 273, None]


async def test_album_track_becomes_selectable_only_after_full_detail_fetch(extractor, tdb):
    source = extracted(song_title="StibNight feat. 花隈千冬", album_title="StibNight")
    tdb.search_albums.return_value = [
        AlbumDetail(
            id=28755,
            name="StibNight",
            tracks=[
                {"song": {"id": 176504, "name": "Unrelated track"}},
                {"song": {"id": 176505, "name": "StibNight"}},
                {"song": None, "name": "StibNight"},
            ],
        )
    ]
    tdb.get_song.return_value = SongDetail(
        id=176505,
        name="StibNight",
        lengthSeconds=286,
        artists=[{"name": "Yutaka Kouzaki", "effectiveRoles": "Arranger"}],
        albums=[{"id": 28755, "name": "StibNight", "artistString": "Studio-Stardustglass"}],
    )
    candidates, details, trace = await extractor._candidates(source, None)
    tdb.get_song.assert_awaited_once_with(176505)
    song = next(c for c in candidates if c.entity_type == "song")
    assert song.duration_seconds == 286 and song.artist_names == ["Yutaka Kouzaki"]
    assert "Album StibNight: Studio-Stardustglass" in song.artist_credits
    assert isinstance(details["song:176505"], SongDetail)
    assert trace[-1] == {
        "entity": "song",
        "source": "album_track",
        "linked_id": 176505,
        "album_ids": [28755],
        "titles": [source.song_title],
        "ids": [176505],
        "status": "found",
    }
    validate_selection(
        candidates, source, Decision(action="match", matches=["song:176505"], reason="Recording")
    )
    with pytest.raises(ValueError, match="outside"):
        validate_selection(
            candidates,
            source,
            Decision(action="match", matches=["song:176504"], reason="Album membership alone"),
        )
    assert source.song_title == "StibNight feat. 花隈千冬"


async def test_album_expansion_accepts_track_labels_and_aliases_and_deduplicates(extractor, tdb):
    tdb.search_albums.return_value = [
        AlbumDetail(
            id=i,
            name="Release",
            tracks=[
                {"name": "BURNIN' BLOOD", "song": {"id": 1, "name": "Catalog label"}},
                {"song": {"id": 2, "name": "日本語", "additionalNames": "Romanized, English name"}},
            ],
        )
        for i in [10, 20]
    ]
    tdb.get_song.side_effect = lambda song_id: SongDetail(id=song_id, name="Full record")
    source = extracted(
        video_type="composite_tracks",
        album_title="Release",
        tracks=[
            {"title": "BURNIN’ BLOOD"},
            {"title": "English name"},
        ],
    )
    candidates, _, trace = await extractor._candidates(source, None)
    assert [c.args[0] for c in tdb.get_song.await_args_list] == [1, 2]
    assert all(t["album_ids"] == [10, 20] for t in trace if t.get("source") == "album_track")
    validate_selection(
        candidates,
        source,
        Decision(action="match", matches=["song:1", "song:2"], reason="Both tracks"),
    )


async def test_album_track_already_in_search_pool_is_not_refetched(extractor, tdb):
    tdb.search_songs.return_value = [SongDetail(id=1, name="Song")]
    tdb.search_albums.return_value = [
        AlbumDetail(
            id=10,
            name="Release",
            tracks=[{"song": {"id": 1, "name": "Song"}}],
        )
    ]
    _, _, trace = await extractor._candidates(
        extracted(song_title="Song", album_title="Release"), None
    )
    tdb.get_song.assert_not_called()
    assert trace[-1]["status"] == "already_candidate"


@pytest.mark.parametrize("kind", ["full_album", "unknown", "preview"])
async def test_no_blanket_expansion_of_album_tracks(extractor, tdb, kind):
    tdb.search_albums.return_value = [
        AlbumDetail(
            id=10,
            name="Release",
            tracks=[{"song": {"id": 1, "name": "Song"}}],
        )
    ]
    await extractor._candidates(
        extracted(video_type=kind, song_title="Song", album_title="Release"), None
    )
    tdb.get_song.assert_not_called()


@pytest.mark.parametrize("many_titles,limit", [(False, 3), (True, 10)])
async def test_album_detail_fetches_are_bounded_and_skips_are_visible(
    extractor, tdb, many_titles, limit
):
    names = [f"Song {i}" if many_titles else "Song" for i in range(12)]
    tdb.search_albums.return_value = [
        AlbumDetail(
            id=10,
            name="Release",
            tracks=[{"song": {"id": i + 1, "name": title}} for i, title in enumerate(names)],
        )
    ]
    tdb.get_song.side_effect = lambda song_id: SongDetail(id=song_id, name=names[song_id - 1])
    source = extracted(
        video_type="composite_tracks",
        album_title="Release",
        tracks=[{"title": title} for title in dict.fromkeys(names)],
    )
    _, _, trace = await extractor._candidates(source, None)
    assert tdb.get_song.await_count == limit
    assert sum(t.get("status") == "limit_reached" for t in trace) == 12 - limit


@pytest.mark.parametrize("failure", [404, 503, "timeout"])
async def test_album_detail_failure_is_not_silently_a_catalog_miss(extractor, tdb, failure):
    tdb.search_albums.return_value = [
        AlbumDetail(
            id=10,
            name="Release",
            tracks=[{"song": {"id": 1, "name": "Song"}}],
        )
    ]
    if failure == "timeout":
        tdb.get_song.side_effect = httpx.ReadTimeout("Unavailable")
    else:
        response = httpx.Response(
            failure, request=httpx.Request("GET", "https://touhoudb.com/api/songs/1")
        )
        tdb.get_song.side_effect = httpx.HTTPStatusError(
            "Unavailable", request=response.request, response=response
        )
    call = extractor._candidates(extracted(song_title="Song", album_title="Release"), None)
    if failure == 404:
        candidates, _, trace = await call
        assert [c.entity_type for c in candidates] == ["album"]
        assert trace[-1]["status"] == "not_found" and trace[-1]["ids"] == []
    else:
        with pytest.raises(httpx.ReadTimeout if failure == "timeout" else httpx.HTTPStatusError):
            await call


@pytest.mark.parametrize(
    "title,catalog_title",
    [
        ("華人小娘 feat.ytr", "華人小娘"),
        ("ハートフェルトユニバース", "ハートフェルト・ユニバース"),
        ("ハートフェルト・ユニバース", "ハートフェルトユニバース"),
    ],
)
async def test_audit_title_gaps_retrieve_album_track_without_rewriting_metadata(
    extractor, tdb, title, catalog_title
):
    source = extracted(song_title=title, album_title="Release")
    before = source.model_dump()
    tdb.search_albums.return_value = [
        AlbumDetail(id=10, name="Release", tracks=[{"song": {"id": 1, "name": catalog_title}}])
    ]
    tdb.get_song.return_value = SongDetail(id=1, name=catalog_title, lengthSeconds=240)
    candidates, _, trace = await extractor._candidates(source, None)
    tdb.get_song.assert_awaited_once_with(1)
    assert next(c for c in candidates if c.entity_type == "song").name == catalog_title
    validate_selection(
        candidates, source, Decision(action="match", matches=["song:1"], reason="Recording")
    )
    assert trace[-1]["source"] == "album_track" and trace[-1]["status"] == "found"
    assert source.model_dump() == before


async def test_compact_spelling_can_find_direct_song_candidate(extractor, tdb):
    tdb.search_songs.side_effect = [[], [SongDetail(id=1, name="ハートフェルトユニバース")]]
    candidates, _, _ = await extractor._candidates(
        extracted(song_title="ハートフェルト・ユニバース"), None
    )
    assert [c.id for c in candidates] == [1]
    assert [call.args[0] for call in tdb.search_songs.await_args_list] == [
        "ハートフェルト ユニバース",
        "ハートフェルトユニバース",
    ]


def test_local_title_ranking_preserves_specificity_and_latin_word_boundaries():
    title = "ハートフェルト・ユニバース (FN2 Remix)"
    assert len(title_search_names(title)) == 3
    # Even when the query budget is exhausted, local album comparison sees the core spelling.
    full_rank = title_match_rank(title, ["ハートフェルトユニバース (FN2 Remix)"])
    core_rank = title_match_rank(title, ["ハートフェルトユニバース"])
    assert full_rank is not None and core_rank is not None and full_rank < core_rank
    assert title_match_rank("Black Out", ["Blackout"]) is None
    assert title_match_rank("曲名 Version 2", ["曲名 Version2"]) is None
