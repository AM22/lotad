"""Search variants broaden retrieval without rewriting recording identities."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from lotad.agents.catalog_search import circle_search_name, title_search_names
from lotad.agents.openai_extractor import OpenAIExtractor
from lotad.agents.shared_contracts import Extraction
from lotad.config import Settings
from lotad.ingestion.touhoudb_models import AlbumDetail, SongDetail


@pytest.mark.parametrize(
    "name,expected",
    [
        ("BURNIN’ BLOOD", ["BURNIN BLOOD"]),
        ("唐傘神霊怪談物語 feat. ｙｔｒ", ["唐傘神霊怪談物語 feat ytr", "唐傘神霊怪談物語"]),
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
    title = "Title feat. Singer"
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
