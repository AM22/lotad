from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from lotad.cli import originals as cli
from lotad.ingestion.wiki_game_slugs import GAMES_BY_SHORT_NAME


@pytest.mark.parametrize("dry_run", [True, False])
@pytest.mark.parametrize("character_id,outcome", [(None, None), (7, "inserted"), (7, "unchanged")])
async def test_enrich_one_game_resolves_characters_and_counts_changes(
    monkeypatch, dry_run, character_id, outcome
):
    engine = MagicMock()
    client = MagicMock()
    client.get_song_listing = AsyncMock(
        return_value={"Stage 5 boss - Sakuya Izayoi's theme": "'''月時計'''"}
    )
    monkeypatch.setattr(cli, "get_work_by_short_name", lambda *args: 1)
    monkeypatch.setattr(cli, "find_reviewed_original_song", lambda *args: None)
    monkeypatch.setattr(
        cli, "list_originals_for_work", lambda *args: [SimpleNamespace(id=2, name="月時計")]
    )
    matcher = MagicMock(return_value=character_id)
    update = MagicMock(return_value=(True, True))
    link = MagicMock(return_value=outcome)
    appearance = MagicMock()
    monkeypatch.setattr(cli, "match_character_by_name", matcher)
    monkeypatch.setattr(cli, "update_original_song_stage_boss", update)
    monkeypatch.setattr(cli, "link_character_to_original", link)
    monkeypatch.setattr(cli, "upsert_character_work", appearance)

    stats = await cli._enrich_one_game(
        client=client,
        game=GAMES_BY_SHORT_NAME["EoSD"],
        engine=engine,
        dry_run=dry_run,
        no_spell_cards=True,
    )
    assert matcher.call_args.args[0] == "Sakuya Izayoi"
    assert stats["stage_updates"] == stats["is_boss_updates"] == 1
    assert stats["char_unresolved"] == int(character_id is None)
    assert stats["char_links_high"] == int(outcome == "inserted")
    assert update.call_args.kwargs["dry_run"] is dry_run
    if character_id is not None:
        assert link.call_args.kwargs["dry_run"] is dry_run
    if dry_run:
        engine.begin.assert_not_called()
        appearance.assert_not_called()


@pytest.mark.parametrize("dry_run", [True, False])
@pytest.mark.parametrize("owners", [None, [], ["Sakuya Izayoi", "Unknown", "Sakuya Izayoi"]])
@pytest.mark.parametrize("new_task", [True, False])
async def test_link_spell_card_owners_reviews_missing_pages_and_resolves_names(
    monkeypatch, dry_run, owners, new_task
):
    engine = MagicMock()
    client = MagicMock()
    client.get_spell_card_owners = AsyncMock(return_value=owners)
    matcher = MagicMock(side_effect=lambda name, conn: 7 if name == "Sakuya Izayoi" else None)
    link = MagicMock(return_value="unchanged")
    create = MagicMock(return_value=new_task)
    monkeypatch.setattr(cli, "match_character_by_name", matcher)
    monkeypatch.setattr(cli, "link_character_to_original", link)
    monkeypatch.setattr(cli, "create_review_character_mapping_task", create)
    monkeypatch.setattr(cli, "has_reviewed_character_mapping", lambda *args: False)
    stats = {"char_unresolved": 0, "char_links_medium": 0, "tasks_review_character": 0}
    await cli._link_spell_card_owners(
        client=client,
        game=GAMES_BY_SHORT_NAME["EoSD"],
        engine=engine,
        original_song_id=2,
        work_id=1,
        stage=5,
        heading_line="Stage 5 theme",
        japanese_title="月時計",
        cache={},
        stats=stats,
        dry_run=dry_run,
    )
    assert create.call_count == 1
    data = create.call_args.kwargs["data"]
    assert data["spell_card_page_missing"] is (owners is None)
    assert data["spell_card_owners"] == list(dict.fromkeys(owners or []))
    assert create.call_args.kwargs["dry_run"] is dry_run
    assert stats["tasks_review_character"] == int(new_task)
    assert stats["char_links_medium"] == 0
    assert stats["char_unresolved"] == int(bool(owners))
    assert matcher.call_count == (2 if owners else 0)
    if dry_run:
        engine.begin.assert_not_called()
