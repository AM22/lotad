"""Regression tests against API responses captured in the user's browser."""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest

from lotad.cli import originals as cli
from lotad.config import Settings
from lotad.ingestion.touhouwiki_client import TouhouWikiClient
from lotad.ingestion.touhouwiki_parser import (
    extract_japanese_title,
    parse_music_rooms,
    parse_section_heading,
    parse_spell_card_owners,
    spell_card_pages,
)
from lotad.ingestion.wiki_game_slugs import GAMES_BY_SHORT_NAME

FIXTURES = Path(__file__).parent / "fixtures" / "touhouwiki"


def capture(name):
    return json.loads((FIXTURES / f"{name}.json").read_text())


def music(name):
    return {
        extract_japanese_title(body): parse_section_heading(category, final_stage_number=6)
        for category, body in parse_music_rooms(capture(name)["parse"]["wikitext"]).items()
    }


@pytest.fixture
def client():
    return TouhouWikiClient(
        Settings(database_url="sqlite://", anthropic_api_key="test", youtube_api_key="test")
    )


@pytest.mark.parametrize("name,count", [("eosd_music", 18), ("pcb_music", 20), ("in_music", 21)])
def test_captured_music_preserves_every_title(name, count):
    themes = music(name)
    assert len(themes) == count
    assert all(themes)
    assert all(value is not None for value in themes.values())
    assert not any("{{" in title or "<ref" in title for title in themes)


def test_pcb_individual_sisters_second_theme_and_phantasm():
    themes = music("pcb_music")
    assert themes["幽霊楽団　～ Phantom Ensemble"].character_names == (
        "Lunasa Prismriver",
        "Merlin Prismriver",
        "Lyrica Prismriver",
    )
    assert themes["ボーダーオブライフ"].character_names == ("Yuyuko Saigyouji",)
    assert themes["ボーダーオブライフ"].is_boss
    assert themes["妖々跋扈"].stage == 7
    assert not themes["妖々跋扈"].is_phantasm
    assert themes["妖々跋扈　～ Who done it!"].is_phantasm


def test_in_routes_markup_and_special_categories():
    themes = music("in_music")
    assert themes["少女綺想曲　～ Dream Battle"].character_names == ("Reimu Hakurei",)
    assert themes["恋色マスタースパーク"].stage == 4
    assert themes["千年幻想郷　～ History of the Moon"].stage == 6
    assert themes["竹取飛翔　～ Lunatic Princess"].stage == 6
    assert themes["ヴォヤージュ1970"].character_names == ("Eirin Yagokoro", "Kaguya Houraisan")
    assert themes["ヴォヤージュ1970"].stage is None
    assert themes["東方妖怪小町"].stage is None
    assert themes["月見草"].stage == 8


def test_extra_phantom_is_not_pcb_phantasm():
    theme = music("eosd_music")["スカーレットデビルは遅れて顕れる"]
    assert theme.stage == 7
    assert theme.is_boss
    assert theme.character_names == ("Flandre Scarlet",)
    assert not theme.is_phantasm


def test_captured_tabber_spell_cards():
    owners = parse_spell_card_owners(capture("in_stage4a")["parse"]["wikitext"])
    assert len(owners) == 23
    assert set(owners) == {"Reimu Hakurei"}


def test_index_uses_targets_not_final_labels():
    pages = spell_card_pages(
        (FIXTURES / "in_spell_index_excerpt.txt").read_text(), "Imperishable_Night"
    )
    assert pages[4, False] == [
        "Imperishable Night/Spell Cards/Stage 4A",
        "Imperishable Night/Spell Cards/Stage 4B",
    ]
    assert pages[6, False] == [
        "Imperishable Night/Spell Cards/Stage 6A",
        "Imperishable Night/Spell Cards/Stage 6B",
    ]
    assert len(pages) == 7
    assert not any("Last Word" in page for group in pages.values() for page in group)


@pytest.mark.parametrize("missing_b", [False, True])
async def test_client_combines_routes_or_reports_incomplete(client, missing_b):
    # Stage 4A and index are captured; Stage 4B is a synthetic owner-only response.
    sources = {
        "Imperishable_Night/Spell Cards": (FIXTURES / "in_spell_index_excerpt.txt").read_text(),
        "Imperishable Night/Spell Cards/Stage 4A": capture("in_stage4a")["parse"]["wikitext"],
        "Imperishable Night/Spell Cards/Stage 4B": (
            None if missing_b else "{{Spell Card Info|owner=Marisa Kirisame}}"
        ),
    }
    client._fetch_wikitext = AsyncMock(side_effect=sources.__getitem__)
    assert await client.get_spell_card_owners("Imperishable_Night", 4) == (
        None if missing_b else ["Reimu Hakurei", "Marisa Kirisame"]
    )


async def test_verified_api_path_and_music_request(client):
    client._http = MagicMock()
    client._http.get = AsyncMock(
        return_value=httpx.Response(
            200, json=capture("in_music"), request=httpx.Request("GET", "https://test/api.php")
        )
    )
    assert len(await client.get_song_listing("Imperishable_Night")) == 21
    args = client._http.get.await_args
    assert args.args == ("/api.php",)
    assert args.kwargs["params"]["page"] == "Imperishable_Night/Music"
    assert args.kwargs["params"]["formatversion"] == "2"


@pytest.mark.parametrize(
    "data",
    [
        {"error": {"code": "ratelimited"}},
        {},
        {"parse": {"title": "Missing text"}},
    ],
)
async def test_api_failures_are_not_reported_as_missing_pages(client, data):
    client._get = AsyncMock(return_value=data)
    with pytest.raises(ValueError):
        await client._fetch_wikitext("test")


async def test_legitimate_missing_page(client):
    client._get = AsyncMock(return_value={"error": {"code": "missingtitle"}})
    assert await client._fetch_wikitext("test") is None


@pytest.mark.parametrize(
    "text",
    [
        "No templates",
        "{{MusicRoom|category=Title theme}}",
        "{{MusicRoom|category=Title theme|title=One}}{{MusicRoom|category=Title theme|title=Two}}",
    ],
)
def test_unrecognized_music_page_fails_visibly(text):
    with pytest.raises(ValueError):
        parse_music_rooms(text)


@pytest.mark.parametrize(
    "name,short,matched,review",
    [
        ("eosd_music", "EoSD", 18, 0),
        ("pcb_music", "PCB", 20, 0),
        ("in_music", "IN", 19, 2),
    ],
)
@pytest.mark.parametrize("dry_run", [False, True])
async def test_captured_music_flows_to_db_helpers(
    client, monkeypatch, name, short, matched, review, dry_run
):
    client._fetch_wikitext = AsyncMock(return_value=capture(name)["parse"]["wikitext"])
    titles = list(music(name))
    engine = MagicMock()
    result = engine.connect.return_value.__enter__.return_value.execute.return_value
    result.first.return_value = None
    result.mappings.return_value.first.return_value = None
    monkeypatch.setattr(cli, "get_work_by_short_name", lambda *args: 1)
    monkeypatch.setattr(
        cli,
        "list_originals_for_work",
        lambda *args: [SimpleNamespace(id=i + 1, name=title) for i, title in enumerate(titles)],
    )
    update = MagicMock(return_value=(True, True))
    link = MagicMock(return_value="inserted")
    task = MagicMock(return_value=True)
    character = MagicMock(return_value=123)
    monkeypatch.setattr(cli, "update_original_song_stage_boss", update)
    monkeypatch.setattr(cli, "link_character_to_original", link)
    monkeypatch.setattr(cli, "create_fill_missing_info_task", task)
    monkeypatch.setattr(cli, "match_character_by_name", character)
    monkeypatch.setattr(cli, "upsert_character_work", MagicMock())
    stats = await cli._enrich_one_game(
        client=client,
        game=GAMES_BY_SHORT_NAME[short],
        engine=engine,
        dry_run=dry_run,
        no_spell_cards=True,
    )
    assert stats["themes_matched"] == matched
    assert task.call_count == review
    assert update.call_count == matched
    assert all(c.kwargs["dry_run"] is dry_run for c in update.call_args_list)
    assert all(c.kwargs["dry_run"] is dry_run for c in link.call_args_list)
    assert all(c.kwargs["data"]["metadata_needs_review"] for c in task.call_args_list)
    if short == "PCB":
        names = {c.args[0] for c in character.call_args_list}
        assert {"Lunasa Prismriver", "Merlin Prismriver", "Lyrica Prismriver"} <= names
        assert "Prismriver Sisters" not in names
    if dry_run:
        engine.begin.assert_not_called()


async def test_wiki_client_enables_http2(client, monkeypatch):
    from lotad.ingestion import touhouwiki_client as module

    http = MagicMock()
    http.__aenter__ = AsyncMock()
    http.__aexit__ = AsyncMock()
    factory = MagicMock(return_value=http)
    monkeypatch.setattr(module, "build_async_client", factory)
    async with client:
        assert factory.call_args.kwargs["http2"] is True


def test_live_eosd_nested_owner_templates():
    owners = parse_spell_card_owners(capture("eosd_stage2")["parse"]["wikitext"])
    assert len(owners) == 15
    assert set(owners) == {"Cirno"}


@pytest.mark.parametrize("include_used", [True, False])
def test_unused_tracks_are_excluded_before_duplicate_category_check(include_used):
    # Synthetic wikitext modeled on the three Unused rows in the user's SoEW screenshot.
    text = """
    {{MusicRoom|category=Unused|title=博麗神社境内}}
    {{MusicRoom|category=Unused|title=陽落ちて}}
    {{MusicRoom|category= Unused |title=封魔終演}}
    {{MusicRoom|category=UNUSED|title=Another unused track}}
    """
    if include_used:
        text += "{{MusicRoom|category=Stage 1 theme|title=Used stage music}}"
    sections = parse_music_rooms(text)
    assert list(sections) == (["Stage 1 theme"] if include_used else [])
    assert [extract_japanese_title(body) for body in sections.values()] == (
        ["Used stage music"] if include_used else []
    )


@pytest.mark.parametrize(
    "category",
    [
        "Unused (original version)",
        "unused (alternate theme)",
        "Unused theme",
        "Unused - alternate version",
        "UNUSED (Music Room)",
    ],
)
def test_unused_category_with_description_is_excluded(category):
    text = (
        f"{{{{MusicRoom|category={category}|title=Unused one}}}}"
        f"{{{{MusicRoom|category={category}|title=Unused two}}}}"
        "{{MusicRoom|category=Stage 1 theme|title=Used music}}"
    )
    assert list(parse_music_rooms(text)) == ["Stage 1 theme"]


def test_unused_filter_requires_a_leading_whole_word():
    for category in ("Unusedness", "Stage 1 theme (unused arrangement)"):
        text = f"{{{{MusicRoom|category={category}|title=Music}}}}"
        assert list(parse_music_rooms(text)) == [category]
