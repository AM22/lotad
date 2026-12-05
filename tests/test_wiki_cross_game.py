"""Cross-game fixtures captured from the live wiki during the browser audit."""

import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from lotad.cli import originals as cli
from lotad.ingestion.touhouwiki_parser import (
    extract_japanese_title,
    parse_music_rooms,
    parse_section_heading,
    parse_spell_card_owners,
    spell_card_pages,
)
from lotad.ingestion.wiki_game_slugs import GAMES, GAMES_BY_SHORT_NAME

ROOT = Path(__file__).parent / "fixtures" / "touhouwiki" / "audit"
COUNTS = dict(
    SoEW=15,
    PoDD=19,
    LLS=21,
    MS=22,
    EoSD=18,
    PCB=20,
    IN=21,
    PoFV=19,
    MoF=17,
    SA=17,
    UFO=17,
    TD=17,
    DDC=17,
    LoLK=17,
    HSiFS=17,
    WBaWC=17,
    UM=17,
    UDoALG=22,
    FW=18,
    SG=19,
    KG=10,
)


def entries(short):
    game = GAMES_BY_SHORT_NAME[short]
    data = json.loads((ROOT / (game.wiki_slug + "__Music.json")).read_text())
    return parse_music_rooms(data["wikitext"])


@pytest.mark.parametrize("game", GAMES, ids=lambda game: game.works_short_name)
def test_every_configured_game_has_a_captured_parseable_music_page(game):
    themes = entries(game.works_short_name)
    assert len(themes) == COUNTS[game.works_short_name]
    assert all(extract_japanese_title(body) for body in themes.values())


def test_td_uncategorized_variants_and_th19_unnamed_entries_are_reported(caplog):
    assert len(entries("TD")) == 17
    assert "missing category or title" in caplog.text
    assert "霊界バージョン" in caplog.text
    caplog.clear()
    assert len(entries("UDoALG")) == 22
    assert "Pre-Battle Conversation theme 1" in caplog.text


@pytest.mark.parametrize("short,count", [("PoDD", 9), ("PoFV", 14), ("UDoALG", 19), ("KG", 9)])
def test_versus_character_themes_have_no_inferred_stage_or_boss(short, count):
    themes = [parse_section_heading(c, final_stage_number=0) for c in entries(short)]
    characters = [p for p in themes if p and p.character_only]
    assert len(characters) == count
    assert all(p.stage is None and p.character_names for p in characters)


def test_lls_character_before_stage_heading():
    themes = [parse_section_heading(c, final_stage_number=6) for c in entries("LLS")]
    themes = [p for p in themes if p and p.stage == 1 and p.character_names and not p.is_boss]
    assert {p.character_name for p in themes} == {"Reimu Hakurei", "Marisa Kirisame"}


def test_ufo_extra_stage_link_and_joint_spell_owners():
    index = json.loads((ROOT / "Undefined_Fantastic_Object__Spell_Cards.json").read_text())
    assert spell_card_pages(index["parse"]["wikitext"], "Undefined_Fantastic_Object")[7, False] == [
        "Undefined Fantastic Object/Spell Cards/Extra Stage"
    ]
    stage = json.loads((ROOT / "Undefined_Fantastic_Object__Spell_Cards__Stage_3.json").read_text())
    assert set(parse_spell_card_owners(stage["parse"]["wikitext"])) == {"Ichirin Kumoi", "Unzan"}


@pytest.mark.parametrize("short", ["PoDD", "PoFV", "UDoALG", "KG"])
@pytest.mark.parametrize("dry_run", [True, False])
async def test_character_only_enrichment_links_characters_without_changing_classification(
    monkeypatch, short, dry_run
):
    themes = {
        category: body
        for category, body in entries(short).items()
        if (parsed := parse_section_heading(category, final_stage_number=0))
        and parsed.character_only
    }
    client = MagicMock()
    client.get_song_listing = AsyncMock(return_value=themes)
    engine = MagicMock()
    result = engine.connect.return_value.__enter__.return_value.execute.return_value
    result.first.return_value = None
    engine.begin.return_value.__enter__.return_value.execute.return_value.first.return_value = None
    result.mappings.return_value.first.return_value = None
    monkeypatch.setattr(cli, "get_work_by_short_name", lambda *args: 1)
    monkeypatch.setattr(
        cli,
        "list_originals_for_work",
        lambda *args: [
            SimpleNamespace(id=i + 1, name=extract_japanese_title(body))
            for i, body in enumerate(themes.values())
        ],
    )
    update = MagicMock()
    appearance = MagicMock()
    link = MagicMock(return_value="inserted")
    monkeypatch.setattr(cli, "update_original_song_stage_boss", update)
    monkeypatch.setattr(cli, "upsert_character_work", appearance)
    monkeypatch.setattr(cli, "link_character_to_original", link)
    monkeypatch.setattr(cli, "match_character_by_name", lambda *args: 123)
    stats = await cli._enrich_one_game(
        client=client,
        game=GAMES_BY_SHORT_NAME[short],
        engine=engine,
        dry_run=dry_run,
        no_spell_cards=False,
    )
    assert stats["themes_matched"] == len(themes)
    assert stats["tasks_fill_missing"] == stats["stage_updates"] == stats["is_boss_updates"] == 0
    assert link.call_count >= len(themes)
    assert all(call.kwargs["dry_run"] is dry_run for call in link.call_args_list)
    update.assert_not_called()
    appearance.assert_not_called()
    client.get_spell_card_owners.assert_not_called()
    if dry_run:
        engine.begin.assert_not_called()


@pytest.mark.parametrize(
    "category",
    [
        "Score theme",
        "Score Theme",
        "Name registration",
        "Name Register Theme",
        "Game Over",
    ],
)
def test_utility_categories_are_skipped_but_endings_and_staff_roll_are_kept(category):
    source = (
        f"{{{{MusicRoom|category={category}|title=Utility}}}}"
        "{{MusicRoom|category=Ending theme|title=Ending}}"
        "{{MusicRoom|category=Staff Roll theme|title=Credits}}"
    )
    themes = parse_music_rooms(source)
    assert set(themes) == {"Ending theme", "Staff Roll theme"}
    assert {parse_section_heading(c, final_stage_number=6).stage for c in themes} == {8, 9}


@pytest.mark.parametrize(
    "heading",
    [
        "Stage 4 Boss - [[Known]] and [[Unknown]]'s theme",
        "[[Known]] and [[Unknown]]'s theme",
    ],
)
@pytest.mark.parametrize("dry_run", [True, False])
async def test_unresolved_heading_characters_get_a_review_task(monkeypatch, heading, dry_run):
    engine = MagicMock()
    result = engine.connect.return_value.__enter__.return_value.execute.return_value
    result.first.return_value = None
    engine.begin.return_value.__enter__.return_value.execute.return_value.first.return_value = None
    result.mappings.return_value.first.return_value = None
    client = MagicMock()
    client.get_song_listing = AsyncMock(return_value={heading: "'''Test theme'''"})
    monkeypatch.setattr(cli, "get_work_by_short_name", lambda *args: 1)
    monkeypatch.setattr(
        cli, "list_originals_for_work", lambda *args: [SimpleNamespace(id=10, name="Test theme")]
    )
    monkeypatch.setattr(
        cli, "match_character_by_name", lambda name, conn: 1 if name == "Known" else None
    )
    monkeypatch.setattr(
        cli, "update_original_song_stage_boss", MagicMock(return_value=(False, False))
    )
    monkeypatch.setattr(cli, "upsert_character_work", MagicMock())
    link = MagicMock(return_value="inserted")
    task = MagicMock(return_value=True)
    monkeypatch.setattr(cli, "link_character_to_original", link)
    monkeypatch.setattr(cli, "create_review_character_mapping_task", task)
    stats = await cli._enrich_one_game(
        client=client,
        game=GAMES_BY_SHORT_NAME["PoFV"],
        engine=engine,
        dry_run=dry_run,
        no_spell_cards=True,
    )
    assert (
        stats["char_links_high"] == stats["char_unresolved"] == stats["tasks_review_character"] == 1
    )
    assert task.call_args.kwargs["data"]["unresolved_character_names"] == ["Unknown"]
    assert task.call_args.kwargs["data"]["wiki_character_names"] == ["Known", "Unknown"]
    assert task.call_args.kwargs["dry_run"] is dry_run
    link.assert_called_once()
    if dry_run:
        engine.begin.assert_not_called()
