from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, call

import pytest

from lotad.cli import originals as cli
from lotad.config import Settings
from lotad.ingestion.touhouwiki_client import TouhouWikiClient
from lotad.ingestion.touhouwiki_parser import parse_section_heading
from lotad.ingestion.wiki_game_slugs import GAMES_BY_SHORT_NAME


@pytest.fixture
def client():
    return TouhouWikiClient(
        Settings(
            database_url="sqlite://",
            anthropic_api_key="test",
            youtube_api_key="test",
        )
    )


@pytest.mark.parametrize(
    "heading,is_phantasm",
    [
        ("Extra stage theme", False),
        ("Extra boss - Ran Yakumo's theme", False),
        ("Phantasm stage theme", True),
        ("Phantasm boss - Yukari Yakumo's theme", True),
    ],
)
def test_parse_section_heading_preserves_stage_seven_source(heading, is_phantasm):
    result = parse_section_heading(heading, final_stage_number=6)
    assert result.stage == 7
    assert result.is_phantasm is is_phantasm


@pytest.mark.parametrize(
    "stage,is_phantasm,page",
    [
        (1, False, "Stage_1"),
        (7, False, "Extra"),
        (7, True, "Phantasm"),
    ],
)
@pytest.mark.parametrize("missing", [False, True])
async def test_get_spell_card_owners_uses_only_requested_source(
    client, stage, is_phantasm, page, missing
):
    root = "Perfect Cherry Blossom/Spell Cards"
    client._fetch_wikitext = AsyncMock(
        side_effect={
            "Perfect_Cherry_Blossom/Spell Cards": f"[[/{page}]]",
            f"{root}/{page.replace('_', ' ')}": None if missing else "{{Spell Card|owner=Owner}}",
        }.__getitem__
    )
    result = await client.get_spell_card_owners(
        "Perfect_Cherry_Blossom", stage, is_phantasm=is_phantasm
    )
    assert result == (None if missing else ["Owner"])
    assert client._fetch_wikitext.await_args_list == [
        call("Perfect_Cherry_Blossom/Spell Cards"),
        call(f"{root}/{page.replace('_', ' ')}"),
    ]


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("missing_phantasm", [False, True])
async def test_enrich_one_game_keeps_extra_and_phantasm_owners_separate(
    client,
    monkeypatch,
    reverse,
    missing_phantasm,
):
    sections = [
        ("Extra stage theme", "'''Extra music'''"),
        ("Phantasm stage theme", "'''Phantasm music'''"),
    ]
    client.get_song_listing = AsyncMock(
        return_value=dict(reversed(sections) if reverse else sections)
    )
    sources = {
        "Perfect_Cherry_Blossom/Spell Cards": "[[/Extra]] [[/Phantasm]]",
        "Perfect Cherry Blossom/Spell Cards/Extra": "{{Spell Card|owner=Ran Yakumo}}",
        "Perfect Cherry Blossom/Spell Cards/Phantasm": (
            None if missing_phantasm else "{{Spell Card|owner=Yukari Yakumo}}"
        ),
    }
    client._fetch_wikitext = AsyncMock(side_effect=sources.__getitem__)
    engine = MagicMock()
    result = engine.connect.return_value.__enter__.return_value.execute.return_value
    result.first.return_value = None
    result.mappings.return_value.first.return_value = None
    monkeypatch.setattr(cli, "get_work_by_short_name", lambda *args: 1)
    monkeypatch.setattr(
        cli,
        "list_originals_for_work",
        lambda *args: [
            SimpleNamespace(id=10, name="Extra music"),
            SimpleNamespace(id=20, name="Phantasm music"),
        ],
    )
    update = MagicMock(return_value=(True, False))
    link = MagicMock(return_value="inserted")
    tasks = MagicMock(return_value=True)
    monkeypatch.setattr(cli, "update_original_song_stage_boss", update)
    monkeypatch.setattr(
        cli,
        "match_character_by_name",
        lambda name, conn: {"Ran Yakumo": 1, "Yukari Yakumo": 2}[name],
    )
    monkeypatch.setattr(cli, "link_character_to_original", link)
    monkeypatch.setattr(cli, "create_review_character_mapping_task", tasks)
    await cli._enrich_one_game(
        client=client,
        game=GAMES_BY_SHORT_NAME["PCB"],
        engine=engine,
        dry_run=False,
        no_spell_cards=False,
    )
    client._fetch_wikitext.assert_has_awaits([call(page) for page in sources], any_order=True)
    assert client._fetch_wikitext.await_count == 3
    assert all(c.args[1] == 7 for c in update.call_args_list)
    assert {(c.args[0], c.args[1]) for c in link.call_args_list} == (
        {(10, 1)} if missing_phantasm else {(10, 1), (20, 2)}
    )
    payloads = {c.kwargs["data"]["original_song_id"]: c.kwargs for c in tasks.call_args_list}
    assert "Extra" in payloads[10]["title"]
    assert "Phantasm" in payloads[20]["title"]
    assert payloads[20]["data"]["is_phantasm"] is True
    assert payloads[20]["data"]["spell_card_page_missing"] is missing_phantasm
