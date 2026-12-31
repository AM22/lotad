"""Unit tests for TouhouDBClient — no network or DB required."""

from __future__ import annotations

from unittest.mock import AsyncMock, patch

import httpx
import pytest

from lotad.config import Settings
from lotad.ingestion.touhoudb_client import (
    OriginalChainError,
    TouhouDBClient,
    _extract_additional_original_ids,
)
from lotad.ingestion.touhoudb_models import (
    ArtistForSong,
    ArtistSummary,
    SongDetail,
    SongNotes,
    WebLink,
)


def _song(id: int, original_version_id: int | None) -> SongDetail:
    return SongDetail(id=id, name=f"Song {id}", originalVersionId=original_version_id)


def _credit(artist_id, roles="Default", artist_type="Producer"):
    return ArtistForSong(
        artist=ArtistSummary(id=artist_id, name=f"Artist {artist_id}", artistType=artist_type),
        effectiveRoles=roles,
    )


def _official_song(song_id, parent):
    return _song(song_id, parent).model_copy(update={"artists": [_credit(1)]})


@pytest.mark.parametrize("entity,match_mode", [("songs", "Auto"), ("albums", "Words")])
@pytest.mark.parametrize("artist_id", [None, 5054])
async def test_catalog_search_serializes_supported_filters_and_accurate_preference(
    entity, match_mode, artist_id
):
    """Check the HTTP contract: the API silently ignores the old singular key."""
    settings = Settings(
        _env_file=None, database_url="sqlite://", youtube_api_key="test", touhoudb_max_retries=1
    )
    client = TouhouDBClient(settings)
    requests = []

    def respond(request):
        requests.append(request)
        params = request.url.params
        assert request.url.path == f"/api/{entity}"
        assert params["query"] == "CHERRY"
        assert params["nameMatchMode"] == match_mode
        assert params["preferAccurateMatches"] == "true"
        assert params["maxResults"] == "3"
        assert "artistId" not in params
        assert params.get_list("artistId[]") == ([] if artist_id is None else [str(artist_id)])
        if entity == "songs" and artist_id is not None:
            assert params["artistParticipationStatus"] == "Everything"
        return httpx.Response(200, json={"items": [{"id": 152287, "name": "CHERRY"}]})

    async with httpx.AsyncClient(
        base_url="https://touhoudb.com/api", transport=httpx.MockTransport(respond)
    ) as http:
        client._http = http
        result = await getattr(client, f"search_{entity}")(
            "CHERRY", artist_id=artist_id, max_results=3
        )
    assert [item.id for item in result] == [152287]
    assert len(requests) == 1


@pytest.mark.asyncio
async def test_resolve_original_chain_eastern_story_includes_parent():
    """When the chain resolves to テーマ・オブ・イースタンストーリー (TouhouDB ID 2445),
    the direct parent is also returned as a co-original."""
    # Chain: fan arrangement (999) → ZUN remix (500, originalVersionId=2445)
    #        → Eastern Story (2445, originalVersionId=None)
    side_effects = {
        999: _song(999, original_version_id=500),
        500: _official_song(500, 2445),
        2445: _song(2445, original_version_id=None),
    }

    async def fake_get_song(song_id, **_kwargs):
        return side_effects[song_id]

    async def fake_fetch_notes(song_id, *, strict=False):
        return None

    with (
        patch.object(TouhouDBClient, "get_song", side_effect=fake_get_song),
        patch.object(TouhouDBClient, "_fetch_song_notes", side_effect=fake_fetch_notes),
    ):
        # We need a real client instance but won't make real HTTP calls.
        client = object.__new__(TouhouDBClient)
        result = await client.resolve_original_chain(999)

    assert 2445 in result, "Eastern Story leaf should always be included"
    assert 500 in result, "Direct parent of Eastern Story should be included as co-original"


@pytest.mark.asyncio
async def test_resolve_original_chain_non_eastern_story_unaffected():
    """A normal chain that does NOT end at 2445 should return only the leaf."""
    side_effects = {
        100: _song(100, original_version_id=200),
        200: _song(200, original_version_id=None),
    }

    async def fake_get_song(song_id, **_kwargs):
        return side_effects[song_id]

    async def fake_fetch_notes(song_id, *, strict=False):
        return None

    with (
        patch.object(TouhouDBClient, "get_song", side_effect=fake_get_song),
        patch.object(TouhouDBClient, "_fetch_song_notes", side_effect=fake_fetch_notes),
    ):
        client = object.__new__(TouhouDBClient)
        result = await client.resolve_original_chain(100)

    assert result == [200]
    assert 100 not in result


@pytest.mark.asyncio
async def test_resolve_original_chain_eastern_story_direct_parent_none():
    """If the chain starts directly at Eastern Story (no parent), only 2445 is returned."""

    async def fake_get_song(song_id, **_kwargs):
        return _song(2445, original_version_id=None)

    with patch.object(TouhouDBClient, "get_song", side_effect=fake_get_song):
        client = object.__new__(TouhouDBClient)
        result = await client.resolve_original_chain(2445)

    assert result == [2445]


@pytest.mark.parametrize(
    ("root", "parent", "extras"),
    [
        (
            60731,
            107,
            [
                108,
                109,
                110,
                111,
                112,
                113,
                114,
                115,
                116,
                117,
                118,
                78,
                119,
                120,
                121,
                122,
                123,
                124,
                125,
            ],
        ),
        (143864, 811, [812, 813, 814, 815, 581]),
    ],
)
async def test_resolve_original_chain_reads_medley_source_list(root, parent, extras):
    # Source IDs reproduce the public Originals lists; titles are irrelevant to traversal.
    graph = {
        root: _song(root, parent),
        parent: _official_song(parent, 2445),
        2445: _song(2445, None),
    }
    graph.update({sid: _song(sid, None) for sid in extras})
    notes = SongNotes(
        original="Originals:\n"
        + "\n".join(f"[Source](http://touhoudb.com/S/{sid})" for sid in [parent, *extras])
    )
    get_song = AsyncMock(side_effect=lambda sid, **kw: graph[sid])
    get_notes = AsyncMock(side_effect=lambda sid, **kw: notes if sid == root else None)
    with (
        patch.object(TouhouDBClient, "get_song", get_song),
        patch.object(TouhouDBClient, "_fetch_song_notes", get_notes),
    ):
        result = await object.__new__(TouhouDBClient).resolve_original_chain(root, strict=True)
    assert set(result) == {2445, parent, *extras}
    assert len(result) == len(set(result))
    assert get_song.call_count == len(graph)


async def test_resolve_original_chain_merges_sources_from_intermediate_nodes():
    graph = {1: _song(1, 2), 2: _song(2, 3), 3: _song(3, None), 4: _song(4, 3)}
    graph[1].notes = SongNotes(english="Originals:\n[extra](https://touhoudb.com/S/4)")
    graph[2].notes = SongNotes(original="Originals:\n[shared](https://touhoudb.com/S/4)")
    with (
        patch.object(
            TouhouDBClient, "get_song", AsyncMock(side_effect=lambda sid, **kw: graph[sid])
        ) as fetch,
        patch.object(TouhouDBClient, "_fetch_song_notes", AsyncMock(return_value=None)),
    ):
        assert await object.__new__(TouhouDBClient).resolve_original_chain(1, strict=True) == [3]
    assert fetch.call_count == 4


@pytest.mark.parametrize(("root", "expected"), [(30747, [579]), (30615, [123, 579])])
async def test_resolve_original_chain_reciprocal_notes(root: int, expected: list[int]) -> None:
    graph = {
        30747: _song(30747, 579),
        30615: _song(30615, 123),
        579: _song(579, None),
        123: _song(123, None),
    }
    graph[30747].notes = SongNotes(
        original="Some parts would go on to be used in [ﾑﾁﾑﾁﾀﾞｰ](https://touhoudb.com/S/30615)."
    )
    graph[30615].notes = SongNotes(
        original="Uses some parts from [にとっにとっ！](https://touhoudb.com/S/30747)"
    )
    with patch.object(
        TouhouDBClient, "get_song", AsyncMock(side_effect=lambda sid, **kw: graph[sid])
    ):
        client = object.__new__(TouhouDBClient)
        assert await client.resolve_original_chain(root, strict=True) == expected


def test_extract_additional_original_ids_filters_only_immediate_downstream_links() -> None:
    song = _song(1, 2)
    song.notes = SongNotes(
        english=(
            "This was later sampled in http://touhoudb.com/S/3 and uses [A](https://touhoudb.com/S/4).\n"
            "It WAS LATER ARRANGED INTO [B](https://touhoudb.com/S/5)."
        ),
        original="Originals:\n[C](https://touhoudb.com/S/6)",
    )
    assert _extract_additional_original_ids(song) == {4, 6}


@pytest.mark.parametrize("extra_cycle", [False, True])
async def test_resolve_original_chain_rejects_cycles(extra_cycle):
    graph = {1: _song(1, 2), 2: _song(2, None if extra_cycle else 1), 3: _song(3, 1)}
    graph[1].notes = (
        SongNotes(english="Originals:\n[cycle](https://touhoudb.com/S/3)")
        if extra_cycle
        else SongNotes()
    )
    with (
        patch.object(
            TouhouDBClient, "get_song", AsyncMock(side_effect=lambda sid, **kw: graph[sid])
        ),
        patch.object(TouhouDBClient, "_fetch_song_notes", AsyncMock(return_value=None)),
        pytest.raises(OriginalChainError),
    ):
        await object.__new__(TouhouDBClient).resolve_original_chain(1, strict=True)


async def test_resolve_original_chain_rejects_depth_limit():
    with (
        patch.object(
            TouhouDBClient, "get_song", AsyncMock(side_effect=lambda sid, **kw: _song(sid, sid + 1))
        ),
        patch.object(TouhouDBClient, "_fetch_song_notes", AsyncMock(return_value=None)),
        pytest.raises(OriginalChainError),
    ):
        await object.__new__(TouhouDBClient).resolve_original_chain(1, max_depth=2, strict=True)


async def test_resolve_original_chain_propagates_missing_extra():
    async def fetch(sid, **kwargs):
        if sid == 3:
            raise httpx.HTTPStatusError(
                "missing",
                request=httpx.Request("GET", "https://touhoudb.com"),
                response=httpx.Response(404),
            )
        song = _song(sid, 2 if sid == 1 else None)
        song.notes = SongNotes(english="Originals:\n[missing](https://touhoudb.com/S/3)")
        return song

    with (
        patch.object(TouhouDBClient, "get_song", AsyncMock(side_effect=fetch)),
        pytest.raises(OriginalChainError),
    ):
        await object.__new__(TouhouDBClient).resolve_original_chain(1, strict=True)


def test_extract_additional_original_ids_preserves_unlabelled_references():
    song = _song(1, 2)
    song.notes = SongNotes(
        english=(
            "Inspired by [other](https://touhoudb.com/S/99)\n"
            "Originals:\n[source](https://touhoudb.com/S/2)\n\n"
            "See also:\n[remix](https://touhoudb.com/S/98)"
        )
    )
    song.webLinks = [
        WebLink(url="https://touhoudb.com/S/3", description="Original source"),
        WebLink(url="https://touhoudb.com/S/4", description="Remix"),
        WebLink(url="https://touhoudb.com/S/5", description="Original", disabled=True),
    ]
    assert _extract_additional_original_ids(song) == {2, 3, 4, 98, 99}


async def test_resolve_original_chain_cached_branch_respects_depth_limit():
    graph = {1: _song(1, 2), 2: _song(2, 3), 3: _song(3, None), 4: _song(4, 2)}
    graph[1].notes = SongNotes(english="Originals:\n[longer path](https://touhoudb.com/S/4)")
    with (
        patch.object(
            TouhouDBClient, "get_song", AsyncMock(side_effect=lambda sid, **kw: graph[sid])
        ),
        patch.object(TouhouDBClient, "_fetch_song_notes", AsyncMock(return_value=None)),
        pytest.raises(OriginalChainError),
    ):
        await object.__new__(TouhouDBClient).resolve_original_chain(1, max_depth=3, strict=True)


async def test_resolve_original_chain_innocence_unofficial_links():
    # Public references on 20850 are labelled "TouhouDB - <title>", not "Original".
    extras = [472, 624, 618, 606, 593, 474]
    graph = {sid: _song(sid, None) for sid in [476, *extras]}
    graph[20850] = SongDetail.model_validate(
        {
            "id": 20850,
            "name": "二人の結晶-INNOCENCE-",
            "originalVersionId": 476,
            "webLinks": [
                {
                    "url": f"https://touhoudb.com/S/{sid}",
                    "category": "Reference",
                    "description": "TouhouDB - source title",
                }
                for sid in extras
            ]
            + [
                {
                    "url": "https://soundcloud.com/dawn-records/innocence",
                    "category": "Official",
                    "description": "Song's Preview/Demo",
                }
            ],
            "alternateVersions": [{"id": 999, "name": "Alternate arrangement"}],
        }
    )
    fetch = AsyncMock(side_effect=lambda sid, **kw: graph[sid])
    with (
        patch.object(TouhouDBClient, "get_song", fetch),
        patch.object(TouhouDBClient, "_fetch_song_notes", AsyncMock(return_value=None)),
    ):
        result = await object.__new__(TouhouDBClient).resolve_original_chain(20850, strict=True)
    assert set(result) == {476, *extras}
    assert 999 not in [call.args[0] for call in fetch.call_args_list]


@pytest.mark.parametrize(
    "credits,official",
    [
        ([_credit(1)], True),
        ([_credit(45)], True),
        ([_credit(1, "Arranger, Composer")], True),
        ([_credit(45, "Arranger"), _credit(122, "Instrumentalist")], True),
        ([_credit(1121, "Arranger")], False),
        ([_credit(1121)], False),
        ([_credit(1, "Composer"), _credit(1121, "Arranger")], False),
        ([_credit(1), _credit(1121, "Arranger")], False),
        ([_credit(1, "Arranger"), _credit(1121, "Arranger")], False),
        ([_credit(1, "Composer")], False),
        ([], False),
    ],
)
async def test_eastern_story_cooriginal_requires_official_arranger(credits, official):
    graph = {500: _song(500, 2445), 2445: _song(2445, None)}
    graph[500].artists = credits
    client = object.__new__(TouhouDBClient)
    with (
        patch.object(client, "get_song", new=AsyncMock(side_effect=lambda sid, **kw: graph[sid])),
        patch.object(client, "_fetch_song_notes", new=AsyncMock(return_value=None)),
    ):
        assert await client.resolve_original_chain(500, strict=True) == (
            [2445, 500] if official else [2445]
        )


async def test_eastern_story_fan_arrangement_keeps_other_original_sources():
    graph = {
        999: _song(999, 500),
        500: _song(500, 2445),
        2445: _song(2445, None),
        200: _song(200, None),
    }
    graph[500].artists = [_credit(1121)]
    graph[500].notes = SongNotes(english="Also based on https://touhoudb.com/S/200")
    client = object.__new__(TouhouDBClient)
    with (
        patch.object(client, "get_song", new=AsyncMock(side_effect=lambda sid, **kw: graph[sid])),
        patch.object(client, "_fetch_song_notes", new=AsyncMock(return_value=None)),
    ):
        assert await client.resolve_original_chain(999, strict=True) == [2445, 200]
