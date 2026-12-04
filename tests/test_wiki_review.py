from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import pytest
import sqlalchemy as sa
from click.testing import CliRunner

from lotad.cli import db as db_cli
from lotad.cli import originals as originals_cli
from lotad.cli.tasks import _wiki_wizards, resolve
from lotad.cli.tasks._group import tasks as tasks_cli
from lotad.db import models
from lotad.db.models import ConfidenceLevel, TaskStatus, TaskType
from lotad.ingestion.wiki_enrichment import (
    find_reviewed_original_song,
    has_reviewed_character_mapping,
    link_character_to_original,
)
from lotad.ingestion.wiki_game_slugs import GAMES_BY_SHORT_NAME
from lotad.tasks import wiki_review


@pytest.fixture
def engine(monkeypatch):
    engine = sa.create_engine("sqlite://")
    metadata = sa.MetaData()
    tables = (
        models.works,
        models.characters,
        models.original_songs,
        models.original_song_characters,
        models.tasks,
    )
    for table in (*tables, models.songs, models.youtube_videos):
        copied = table.to_metadata(metadata)
        for column in copied.columns:
            # SQLite provides an isolated transaction test without a live Postgres service.
            if isinstance(column.type, sa.ARRAY):
                column.type = sa.JSON()
    metadata.create_all(engine, tables=[metadata.tables[table.name] for table in tables])
    with engine.begin() as conn:
        conn.execute(
            models.works.insert(),
            [
                {"id": 1, "name": "EoSD", "short_name": "EoSD", "media_type": "GAME"},
                {"id": 2, "name": "PCB", "short_name": "PCB", "media_type": "GAME"},
            ],
        )
        conn.execute(
            models.characters.insert(),
            [
                {"id": 1, "name": "Daiyousei", "name_romanized": "Daiyousei"},
                {"id": 2, "name": "Cirno", "name_romanized": "Cirno"},
                {"id": 3, "name": "Sakuya", "name_romanized": "Sakuya Izayoi"},
            ],
        )
        conn.execute(
            models.original_songs.insert(),
            [
                {"id": 10, "name": "Lunate Elf", "work_id": 1, "stage": 2},
                {"id": 20, "name": "月時計", "work_id": 1, "stage": None},
                {"id": 30, "name": "Other work", "work_id": 2, "stage": None},
            ],
        )
        conn.execute(
            models.original_song_characters.insert().values(
                original_song_id=10,
                character_id=2,
                confidence=ConfidenceLevel.MEDIUM,
            )
        )
        conn.execute(
            models.tasks.insert(),
            [
                {
                    "id": 1,
                    "task_type": TaskType.REVIEW_CHARACTER_MAPPING,
                    "title": "Review",
                    "data": {
                        "source": "touhouwiki_enrich",
                        "original_song_id": 10,
                        "work_id": 1,
                        "japanese_title": "Lunate Elf",
                        "spell_card_page_missing": True,
                    },
                },
                {
                    "id": 2,
                    "task_type": TaskType.FILL_MISSING_INFO,
                    "title": "Match",
                    "data": {
                        "source": "touhouwiki_enrich",
                        "work_id": 1,
                        "japanese_title": "Alternate wiki title",
                        "stage": 5,
                        "is_boss": True,
                        "wiki_character_name": "Sakuya Izayoi",
                    },
                },
            ],
        )
    monkeypatch.setattr(resolve, "get_engine", lambda: engine)
    monkeypatch.setattr(_wiki_wizards, "get_engine", lambda: engine)
    yield engine
    engine.dispose()


def _task(engine, task_id):
    with engine.connect() as conn:
        return (
            conn.execute(sa.select(models.tasks).where(models.tasks.c.id == task_id))
            .mappings()
            .one()
        )


@pytest.mark.parametrize("selected", [[], [1], [2], [1, 2, 1]])
def test_resolve_character_mapping_replaces_promotes_and_records_selection(engine, selected):
    with engine.begin() as conn:
        wiki_review.resolve_character_mapping(conn, 1, selected)
    with engine.connect() as conn:
        links = wiki_review.list_original_characters(conn, 10)
        assert [row["id"] for row in links] == sorted(set(selected))
        assert all(row["confidence"] == ConfidenceLevel.HIGH for row in links)
        assert has_reviewed_character_mapping(10, conn)
        assert link_character_to_original(10, 3, ConfidenceLevel.HIGH, conn) == "unchanged"
    task = _task(engine, 1)
    assert task["status"] == TaskStatus.RESOLVED
    assert task["data"]["reviewed_character_ids"] == sorted(set(selected))
    assert task["resolved_at"] is not None


def test_resolve_character_mapping_rejects_unknown_ids_before_writing(engine):
    with pytest.raises(ValueError, match="Unknown character IDs"), engine.begin() as conn:
        wiki_review.resolve_character_mapping(conn, 1, [999])
    assert _task(engine, 1)["status"] == TaskStatus.OPEN
    with engine.connect() as conn:
        assert wiki_review.list_original_characters(conn, 10)[0]["id"] == 2


def test_resolve_character_mapping_rolls_back_links_if_task_update_fails(engine, monkeypatch):
    def fail(*args):
        raise RuntimeError("simulated task update failure")

    monkeypatch.setattr(wiki_review, "_finish_task", fail)
    with pytest.raises(RuntimeError), engine.begin() as conn:
        wiki_review.resolve_character_mapping(conn, 1, [1])
    with engine.connect() as conn:
        assert wiki_review.list_original_characters(conn, 10)[0]["id"] == 2
    assert _task(engine, 1)["status"] == TaskStatus.OPEN


def test_resolve_character_mapping_rejects_already_resolved_task(engine):
    with engine.begin() as conn:
        wiki_review.resolve_character_mapping(conn, 1, [1])
    with pytest.raises(ValueError, match="no longer open"), engine.begin() as conn:
        wiki_review.resolve_character_mapping(conn, 1, [2])


def test_resolve_missing_theme_saves_match_and_queues_review(engine):
    with engine.begin() as conn:
        wiki_review.resolve_missing_theme(conn, 2, 20)
    with engine.connect() as conn:
        original = wiki_review.get_original(conn, 20)
        assert (original["stage"], original["is_boss"]) == (5, True)
        assert find_reviewed_original_song(1, "Alternate wiki title", conn) == 20
        review = conn.execute(sa.select(models.tasks).where(models.tasks.c.id > 2)).mappings().one()
        assert review["task_type"] == TaskType.REVIEW_CHARACTER_MAPPING
        assert review["data"]["original_song_id"] == 20
    assert _task(engine, 2)["status"] == TaskStatus.RESOLVED


@pytest.mark.parametrize("original_id", [30, 999])
def test_resolve_missing_theme_rejects_wrong_work_or_missing_original(engine, original_id):
    with pytest.raises(ValueError, match="task's work|no longer exists"), engine.begin() as conn:
        wiki_review.resolve_missing_theme(conn, 2, original_id)
    assert _task(engine, 2)["status"] == TaskStatus.OPEN


@pytest.mark.parametrize(
    "input_text,expected_ids", [("c\ny\n", [2]), ("e\n1\ny\n", [1]), ("e\nnone\ny\n", [])]
)
def test_tasks_resolve_character_wizard_saves_confirmed_selection(engine, input_text, expected_ids):
    result = CliRunner().invoke(tasks_cli, ["resolve", "1"], input=input_text)
    assert result.exit_code == 0, result.output
    assert "Spell-card page was missing" in result.output
    assert _task(engine, 1)["data"]["reviewed_character_ids"] == expected_ids


@pytest.mark.parametrize("input_text", ["q\n", "c\nn\n", "e\nq\n"])
def test_tasks_resolve_character_wizard_cancel_preserves_links_and_task(engine, input_text):
    result = CliRunner().invoke(tasks_cli, ["resolve", "1"], input=input_text)
    assert result.exit_code == 0, result.output
    assert _task(engine, 1)["status"] == TaskStatus.OPEN
    with engine.connect() as conn:
        assert (
            wiki_review.list_original_characters(conn, 10)[0]["confidence"]
            == ConfidenceLevel.MEDIUM
        )


def test_tasks_resolve_character_wizard_reprompts_invalid_selection(engine):
    result = CliRunner().invoke(tasks_cli, ["resolve", "1"], input="e\n999\nnot-a-number\n1\ny\n")
    assert result.exit_code == 0, result.output
    assert "Unknown character IDs" in result.output
    assert _task(engine, 1)["data"]["reviewed_character_ids"] == [1]


@pytest.mark.parametrize("confirm,status", [("y", TaskStatus.RESOLVED), ("n", TaskStatus.OPEN)])
def test_tasks_resolve_missing_theme_wizard_requires_confirmation(engine, confirm, status):
    result = CliRunner().invoke(tasks_cli, ["resolve", "2"], input=f"s\n20\na\n{confirm}\n")
    assert result.exit_code == 0, result.output
    assert _task(engine, 2)["status"] == status


@pytest.mark.parametrize(
    "task_id,handler", [(1, "_resolve_generic"), (2, "_resolve_fill_missing_info")]
)
def test_tasks_resolve_preserves_non_wiki_handlers(engine, monkeypatch, task_id, handler):
    with engine.begin() as conn:
        conn.execute(models.tasks.update().where(models.tasks.c.id == task_id).values(data={}))
    callback = MagicMock()
    monkeypatch.setattr(resolve, handler, callback)
    result = CliRunner().invoke(tasks_cli, ["resolve", str(task_id)])
    assert result.exit_code == 0, result.output
    callback.assert_called_once()


async def test_enrich_one_game_missing_page_persists_one_review_task_across_reruns(engine):
    with engine.begin() as conn:
        conn.execute(models.tasks.delete().where(models.tasks.c.id == 1))
    client = MagicMock()
    client.get_song_listing = AsyncMock(return_value={"Stage 2 theme": "'''Lunate Elf'''"})
    client.get_spell_card_owners = AsyncMock(return_value=None)
    for expected_new_tasks in (1, 0):
        stats = await originals_cli._enrich_one_game(
            client=client,
            game=GAMES_BY_SHORT_NAME["EoSD"],
            engine=engine,
            dry_run=False,
            no_spell_cards=False,
        )
        assert stats["tasks_review_character"] == expected_new_tasks
    with engine.connect() as conn:
        row = (
            conn.execute(
                sa.select(models.tasks).where(
                    models.tasks.c.task_type == TaskType.REVIEW_CHARACTER_MAPPING,
                )
            )
            .mappings()
            .one()
        )
        assert row["data"]["spell_card_page_missing"] is True
        assert row["data"]["spell_card_owners"] == []


async def test_enrich_one_game_reuses_manual_match_and_preserves_reviewed_characters(engine):
    with engine.begin() as conn:
        wiki_review.resolve_missing_theme(conn, 2, 20)
        wiki_review.resolve_character_mapping(conn, 1, [1])
    client = MagicMock()
    client.get_song_listing = AsyncMock(
        return_value={
            "Stage 2 theme": "'''Lunate Elf'''",
            "Stage 5 boss - Sakuya Izayoi's theme": "'''Alternate wiki title'''",
        }
    )
    client.get_spell_card_owners = AsyncMock(return_value=["Cirno"])
    stats = await originals_cli._enrich_one_game(
        client=client,
        game=GAMES_BY_SHORT_NAME["EoSD"],
        engine=engine,
        dry_run=True,
        no_spell_cards=False,
    )
    assert stats["themes_matched"] == 2
    assert stats["themes_unmatched"] == 0
    assert stats["tasks_review_character"] == 0
    assert stats["char_links_high"] == 1
    client.get_spell_card_owners.assert_not_called()


async def test_enrich_one_game_dry_run_executes_only_reads(engine):
    statements = []
    sa.event.listen(
        engine, "before_cursor_execute", lambda conn, cursor, sql, *args: statements.append(sql)
    )
    client = MagicMock()
    client.get_song_listing = AsyncMock(
        return_value={
            "Stage 2 theme": "'''Lunate Elf'''",
            "Stage 5 boss - Sakuya Izayoi's theme": "'''月時計'''",
            "Stage 6 theme": "'''No match'''",
        }
    )
    client.get_spell_card_owners = AsyncMock(return_value=None)
    stats = await originals_cli._enrich_one_game(
        client=client,
        game=GAMES_BY_SHORT_NAME["EoSD"],
        engine=engine,
        dry_run=True,
        no_spell_cards=False,
    )
    assert stats["stage_updates"] == stats["is_boss_updates"] == 1
    assert stats["char_links_high"] == 1
    assert stats["tasks_fill_missing"] == 1
    assert stats["tasks_review_character"] == 0
    assert statements and all(sql.lstrip().startswith("SELECT") for sql in statements)


async def test_special_theme_review_keeps_metadata_and_is_reused(engine):
    data = dict(_task(engine, 2)["data"])
    data.update(
        stage=None,
        metadata_needs_review=True,
        wiki_slug="Embodiment_of_Scarlet_Devil",
        wiki_character_names=["Eirin Yagokoro", "Kaguya Houraisan"],
    )
    with engine.begin() as conn:
        conn.execute(models.tasks.update().where(models.tasks.c.id == 2).values(data=data))
    result = CliRunner().invoke(tasks_cli, ["resolve", "2"], input="S\n10\ny\n")
    assert result.exit_code == 0, result.output
    assert "keep existing" in " ".join(result.output.split())
    assert "Eirin Yagokoro, Kaguya Houraisan" in result.output
    assert "Embodiment_of_Scarlet_Devil/Music" in result.output
    assert _task(engine, 2)["data"]["resolution_preserved_metadata"]
    with engine.connect() as conn:
        assert wiki_review.get_original(conn, 10)["stage"] == 2
    client = MagicMock()
    client.get_song_listing = AsyncMock(
        return_value={
            "Last Word theme": "{{MusicRoom|category=Last Word theme|title=Alternate wiki title}}",
        }
    )
    stats = await originals_cli._enrich_one_game(
        client=client,
        game=GAMES_BY_SHORT_NAME["EoSD"],
        engine=engine,
        dry_run=False,
        no_spell_cards=True,
    )
    assert stats["themes_matched"] == 1
    assert stats["tasks_fill_missing"] == stats["stage_updates"] == 0
    assert _task(engine, 2)["status"] == TaskStatus.RESOLVED


async def test_versus_manual_match_preserves_classification_and_reuses_character_mapping(engine):
    data = dict(_task(engine, 2)["data"])
    data.update(stage=None, is_boss=False, character_only=True, metadata_needs_review=False)
    with engine.begin() as conn:
        conn.execute(models.tasks.update().where(models.tasks.c.id == 2).values(data=data))
        conn.execute(
            models.original_songs.update()
            .where(models.original_songs.c.id == 20)
            .values(
                stage=5,
                is_boss=True,
            )
        )
    result = CliRunner().invoke(tasks_cli, ["resolve", "2"], input="S\n20\ny\n")
    assert result.exit_code == 0, result.output
    assert "character association only" in result.output
    assert "keep existing" in " ".join(result.output.split())
    with engine.connect() as conn:
        original = wiki_review.get_original(conn, 20)
        assert original["stage"] == 5 and original["is_boss"] is True
    client = MagicMock()
    client.get_song_listing = AsyncMock(
        return_value={
            "[[Sakuya Izayoi]]'s theme": (
                "{{MusicRoom|category=[[Sakuya Izayoi]]'s theme|title=Alternate wiki title}}"
            ),
        }
    )
    stats = await originals_cli._enrich_one_game(
        client=client,
        game=GAMES_BY_SHORT_NAME["EoSD"],
        engine=engine,
        dry_run=False,
        no_spell_cards=True,
    )
    assert stats["themes_matched"] == stats["char_links_high"] == 1
    assert stats["stage_updates"] == stats["is_boss_updates"] == stats["tasks_fill_missing"] == 0
    with engine.connect() as conn:
        assert wiki_review.list_original_characters(conn, 20)[0]["id"] == 3
        original = wiki_review.get_original(conn, 20)
        assert original["stage"] == 5 and original["is_boss"] is True


async def test_reviewed_character_set_does_not_reopen_for_unresolved_heading(engine):
    with engine.begin() as conn:
        wiki_review.resolve_character_mapping(conn, 1, [1])
    client = MagicMock()
    client.get_song_listing = AsyncMock(
        return_value={
            "[[Unknown group]]'s theme": "'''Lunate Elf'''",
        }
    )
    stats = await originals_cli._enrich_one_game(
        client=client,
        game=GAMES_BY_SHORT_NAME["EoSD"],
        engine=engine,
        dry_run=False,
        no_spell_cards=True,
    )
    assert stats["char_unresolved"] == 1
    assert stats["tasks_review_character"] == 0
    with engine.connect() as conn:
        assert [r["id"] for r in wiki_review.list_original_characters(conn, 10)] == [1]
        assert conn.execute(sa.select(sa.func.count()).select_from(models.tasks)).scalar_one() == 2


def _prepare_older_original(engine):
    with engine.begin() as conn:
        conn.execute(
            models.works.update()
            .where(models.works.c.id == 1)
            .values(
                canonical_order=6,
                release_year=2002,
            )
        )
        conn.execute(
            models.works.update()
            .where(models.works.c.id == 2)
            .values(
                name="Story of Eastern Wonderland",
                short_name="SoEW",
                canonical_order=2,
                release_year=1997,
            )
        )
        conn.execute(
            models.original_songs.update()
            .where(models.original_songs.c.id == 30)
            .values(
                name="古い曲",
                name_romanized="Old melody",
                stage=7,
                is_boss=True,
            )
        )


@pytest.mark.parametrize(
    "source_order,target_order,source_year,target_year,expected",
    [
        (19, 12, 2023, 2009, True),
        (12, 19, 2009, 2023, False),
        (8, 7.5, 2004, 2004, True),
        (7.5, 8, 2004, 2004, False),
        (19, None, 2023, 2001, True),
        (None, 6, 2001, 2002, False),
        (None, None, 2001, 2000, True),
        (None, None, 2001, 2001, True),
        (None, None, None, 2000, False),
        (None, None, 2001, None, False),
    ],
)
def test_older_game_eligibility(source_order, target_order, source_year, target_year, expected):
    source = dict(id=1, media_type="GAME", canonical_order=source_order, release_year=source_year)
    target = dict(id=2, media_type="GAME", canonical_order=target_order, release_year=target_year)
    assert wiki_review.is_older_work(target, source) is expected
    assert not wiki_review.is_older_work(source, source)


@pytest.mark.parametrize("selection", ["Old melody\n1", "古い\n1", "B\nSoEW\n1"])
@pytest.mark.parametrize("confirm", ["y", "n"])
def test_older_picker_search_browse_and_confirmation(engine, selection, confirm):
    _prepare_older_original(engine)
    result = CliRunner().invoke(tasks_cli, ["resolve", "2"], input=f"O\n{selection}\n{confirm}\n")
    assert result.exit_code == 0, result.output
    assert "SoEW" in result.output
    assert "keep existing stage=7" in result.output
    task = _task(engine, 2)
    assert task["status"] == (TaskStatus.RESOLVED if confirm == "y" else TaskStatus.OPEN)
    if confirm == "y":
        assert task["data"]["resolved_original_song_id"] == 30
        assert task["data"]["resolution_match_kind"] == "canonical"
        with engine.connect() as conn:
            assert find_reviewed_original_song(1, "Alternate wiki title", conn) == 30
    with engine.connect() as conn:
        original = wiki_review.get_original(conn, 30)
        assert original["stage"] == 7 and original["is_boss"] is True


def test_same_game_preserve_branch(engine):
    result = CliRunner().invoke(tasks_cli, ["resolve", "2"], input="S\n10\nP\ny\n")
    assert result.exit_code == 0, result.output
    assert _task(engine, 2)["data"]["resolution_match_kind"] == "canonical"
    with engine.connect() as conn:
        assert wiki_review.get_original(conn, 10)["stage"] == 2


def test_older_picker_unknown_search_and_back_do_not_write(engine):
    _prepare_older_original(engine)
    result = CliRunner().invoke(tasks_cli, ["resolve", "2"], input="O\nmissing melody\nQ\nQ\n")
    assert result.exit_code == 0, result.output
    assert "No matches" in result.output
    assert _task(engine, 2)["status"] == TaskStatus.OPEN


def test_older_picker_paginates_without_database_ids(engine):
    _prepare_older_original(engine)
    with engine.begin() as conn:
        conn.execute(
            models.original_songs.insert(),
            [
                dict(id=100 + i, name=f"Test {i:02}", name_romanized=f"Melody {i:02}", work_id=2)
                for i in range(15)
            ],
        )
    result = CliRunner().invoke(tasks_cli, ["resolve", "2"], input="O\nMelody\n99\nN\nP\nN\n2\ny\n")
    assert result.exit_code == 0, result.output
    assert "page 2/2" in result.output
    assert "Select a displayed choice" in result.output
    assert _task(engine, 2)["data"]["resolved_original_song_id"] == 113


def test_canonical_save_rejects_future_and_undated_games(engine):
    # Existing fixture's target has no chronology; display and save both exclude it.
    with engine.connect() as conn:
        assert wiki_review.list_older_work_originals(conn, 1) == []
    with pytest.raises(ValueError, match="eligible older"), engine.begin() as conn:
        wiki_review.resolve_missing_theme(conn, 2, 30, canonical=True)
    _prepare_older_original(engine)
    with engine.begin() as conn:
        conn.execute(models.works.update().where(models.works.c.id == 2).values(canonical_order=20))
    with pytest.raises(ValueError, match="eligible older"), engine.begin() as conn:
        wiki_review.resolve_missing_theme(conn, 2, 30, canonical=True)
    assert _task(engine, 2)["status"] == TaskStatus.OPEN


@pytest.mark.parametrize("in_progress", [False, True])
async def test_two_arrangements_share_original_and_review_without_losing_sources(
    engine, in_progress
):
    _prepare_older_original(engine)
    first = dict(_task(engine, 2)["data"])
    second = {**first, "japanese_title": "Second arrangement", "wiki_heading": "Stage 6 boss theme"}
    with engine.begin() as conn:
        conn.execute(
            models.tasks.insert().values(
                id=100, task_type=TaskType.FILL_MISSING_INFO, title="Second match", data=second
            )
        )
        wiki_review.resolve_missing_theme(conn, 2, 30, canonical=True)
    with engine.begin() as conn:
        review = (
            conn.execute(
                sa.select(models.tasks).where(
                    models.tasks.c.task_type == TaskType.REVIEW_CHARACTER_MAPPING,
                    models.tasks.c.data["original_song_id"].as_integer() == 30,
                )
            )
            .mappings()
            .one()
        )
        if in_progress:
            conn.execute(
                models.tasks.update()
                .where(models.tasks.c.id == review["id"])
                .values(status=TaskStatus.IN_PROGRESS)
            )
        wiki_review.resolve_missing_theme(conn, 100, 30, canonical=True)
    with engine.connect() as conn:
        reviews = (
            conn.execute(
                sa.select(models.tasks).where(
                    models.tasks.c.task_type == TaskType.REVIEW_CHARACTER_MAPPING,
                    models.tasks.c.data["original_song_id"].as_integer() == 30,
                )
            )
            .mappings()
            .all()
        )
        assert len(reviews) == 1
        sources = reviews[0]["data"]["wiki_sources"]
        assert {source["japanese_title"] for source in sources} == {
            "Alternate wiki title",
            "Second arrangement",
        }
        assert find_reviewed_original_song(1, "Alternate wiki title", conn) == 30
        assert find_reviewed_original_song(1, "Second arrangement", conn) == 30
    display = CliRunner().invoke(tasks_cli, ["resolve", str(review["id"])], input="Q\n")
    assert "Alternate wiki title" in display.output and "Second arrangement" in display.output
    with engine.begin() as conn:
        wiki_review.resolve_character_mapping(conn, review["id"], [1, 1])
    client = MagicMock()
    client.get_song_listing = AsyncMock(
        return_value={
            "Stage 5 boss - Sakuya Izayoi's theme": "'''Alternate wiki title'''",
            "Stage 6 theme": "'''Second arrangement'''",
        }
    )
    stats = await originals_cli._enrich_one_game(
        client=client,
        game=GAMES_BY_SHORT_NAME["EoSD"],
        engine=engine,
        dry_run=False,
        no_spell_cards=False,
    )
    assert stats["themes_matched"] == 2
    assert (
        stats["stage_updates"] == stats["is_boss_updates"] == stats["tasks_review_character"] == 0
    )
    client.get_spell_card_owners.assert_not_called()
    with engine.connect() as conn:
        original = wiki_review.get_original(conn, 30)
        assert original["stage"] == 7 and original["is_boss"] is True
        assert [row["id"] for row in wiki_review.list_original_characters(conn, 30)] == [1]
        assert (
            conn.execute(sa.select(sa.func.count()).select_from(models.original_songs)).scalar_one()
            == 3
        )


def test_canonical_resolution_rolls_back_mapping_and_review_on_failure(engine, monkeypatch):
    _prepare_older_original(engine)

    def fail(*args):
        raise RuntimeError("finish failed")

    monkeypatch.setattr(wiki_review, "_finish_task", fail)
    with pytest.raises(RuntimeError, match="finish failed"), engine.begin() as conn:
        wiki_review.resolve_missing_theme(conn, 2, 30, canonical=True)
    assert _task(engine, 2)["status"] == TaskStatus.OPEN
    with engine.connect() as conn:
        assert conn.execute(sa.select(sa.func.count()).select_from(models.tasks)).scalar_one() == 2
        assert find_reviewed_original_song(1, "Alternate wiki title", conn) is None


def test_review_source_refresh_keeps_other_sources(engine):
    from lotad.ingestion.wiki_enrichment import create_review_character_mapping_task

    with engine.begin() as conn:
        for title, owners in [("First", ["A"]), ("Second", ["B"]), ("First", ["A", "C"])]:
            create_review_character_mapping_task(
                title="Review",
                data={
                    "source": "touhouwiki_enrich",
                    "original_song_id": 20,
                    "work_id": 1,
                    "japanese_title": title,
                    "spell_card_owners": owners,
                },
                conn=conn,
            )
    with engine.connect() as conn:
        reviews = (
            conn.execute(
                sa.select(models.tasks.c.data).where(
                    models.tasks.c.task_type == TaskType.REVIEW_CHARACTER_MAPPING,
                    models.tasks.c.data["original_song_id"].as_integer() == 20,
                )
            )
            .scalars()
            .all()
        )
        assert len(reviews) == 1
        assert {
            s["japanese_title"]: s["spell_card_owners"] for s in reviews[0]["wiki_sources"]
        } == {
            "First": ["A", "C"],
            "Second": ["B"],
        }


def test_same_year_without_series_order_is_selectable_and_savable(engine):
    _prepare_older_original(engine)
    with engine.begin() as conn:
        conn.execute(
            models.works.update()
            .where(models.works.c.id == 2)
            .values(
                canonical_order=None,
                release_year=2002,
            )
        )
    with engine.begin() as conn:
        assert [row["id"] for row in wiki_review.list_older_work_originals(conn, 1)] == [30]
        wiki_review.resolve_missing_theme(conn, 2, 30, canonical=True)
    assert _task(engine, 2)["data"]["resolved_original_song_id"] == 30


@pytest.mark.parametrize("media_type", ["MUSIC_CD", "BOOK", "GAME"])
@pytest.mark.parametrize(
    "year,expected", [(2003, True), (2004, True), (2005, False), (None, False)]
)
def test_older_work_release_year_eligibility(media_type, year, expected):
    source = dict(id=1, media_type="GAME", canonical_order=8, release_year=2004)
    target = dict(id=2, media_type=media_type, canonical_order=None, release_year=year)
    assert wiki_review.is_older_work(target, source) is expected


def test_non_game_canonical_order_does_not_override_release_year():
    source = dict(id=1, media_type="GAME", canonical_order=8, release_year=2004)
    target = dict(id=2, media_type="MUSIC_CD", canonical_order=1, release_year=2005)
    assert not wiki_review.is_older_work(target, source)
    # The same date rule applies if a future task originates from a non-game work.
    assert wiki_review.is_older_work(source, target)


@pytest.mark.parametrize("media_type", ["MUSIC_CD", "BOOK"])
@pytest.mark.parametrize("selection", ["Old melody\n1", "B\nCD\n1"])
def test_non_game_original_search_browse_and_save(engine, media_type, selection):
    _prepare_older_original(engine)
    with engine.begin() as conn:
        conn.execute(
            models.works.update()
            .where(models.works.c.id == 2)
            .values(
                name="Earlier companion album",
                short_name="CD",
                media_type=media_type,
                canonical_order=None,
            )
        )
    result = CliRunner().invoke(tasks_cli, ["resolve", "2"], input=f"O\n{selection}\ny\n")
    assert result.exit_code == 0, result.output
    assert "older work" in result.output
    task = _task(engine, 2)
    assert task["status"] == TaskStatus.RESOLVED
    assert task["data"]["resolved_original_song_id"] == 30
    assert task["data"]["resolution_match_kind"] == "canonical"
    with engine.connect() as conn:
        original = wiki_review.get_original(conn, 30)
        assert original["stage"] == 7 and original["is_boss"] is True
        assert find_reviewed_original_song(1, "Alternate wiki title", conn) == 30


@pytest.mark.parametrize("year", [2003, None])
@pytest.mark.parametrize("media_type", ["MUSIC_CD", "BOOK"])
def test_non_game_future_or_undated_original_cannot_be_saved(engine, media_type, year):
    _prepare_older_original(engine)
    with engine.begin() as conn:
        conn.execute(
            models.works.update()
            .where(models.works.c.id == 2)
            .values(
                media_type=media_type,
                canonical_order=None,
                release_year=year,
            )
        )
    with engine.connect() as conn:
        assert wiki_review.list_older_work_originals(conn, 1) == []
    with pytest.raises(ValueError, match="eligible older"), engine.begin() as conn:
        wiki_review.resolve_missing_theme(conn, 2, 30, canonical=True)


@pytest.mark.parametrize("canonical", [False, True])
def test_missing_theme_reuses_matching_high_characters(engine, canonical):
    with engine.begin() as conn:
        conn.execute(
            models.original_song_characters.insert().values(
                original_song_id=20, character_id=3, confidence=ConfidenceLevel.HIGH
            )
        )
        wiki_review.resolve_missing_theme(conn, 2, 20, canonical=canonical)
        assert conn.execute(sa.select(sa.func.count()).select_from(models.tasks)).scalar_one() == 2
        assert (
            wiki_review.list_original_characters(conn, 20)[0]["confidence"] == ConfidenceLevel.HIGH
        )
    assert _task(engine, 2)["status"] == TaskStatus.RESOLVED


def test_missing_theme_without_character_evidence_does_not_queue_empty_review(engine):
    data = {**_task(engine, 2)["data"], "wiki_character_name": None, "wiki_character_names": []}
    with engine.begin() as conn:
        conn.execute(models.tasks.update().where(models.tasks.c.id == 2).values(data=data))
        wiki_review.resolve_missing_theme(conn, 2, 20)
        assert conn.execute(sa.select(sa.func.count()).select_from(models.tasks)).scalar_one() == 2


@pytest.mark.parametrize(
    "changes",
    [
        {"wiki_character_name": "Daiyousei"},
        {"wiki_character_names": ["Sakuya Izayoi", "Missing character"]},
        {"unresolved_character_names": ["Missing character"]},
        {"spell_card_page_missing": True},
        {"wiki_sources": [{"wiki_character_names": ["Daiyousei"]}]},
    ],
)
def test_missing_theme_keeps_review_for_conflicting_or_incomplete_high_match(engine, changes):
    data = {**_task(engine, 2)["data"], **changes}
    with engine.begin() as conn:
        conn.execute(models.tasks.update().where(models.tasks.c.id == 2).values(data=data))
        conn.execute(
            models.original_song_characters.insert().values(
                original_song_id=20, character_id=3, confidence=ConfidenceLevel.HIGH
            )
        )
        wiki_review.resolve_missing_theme(conn, 2, 20)
        assert conn.execute(sa.select(sa.func.count()).select_from(models.tasks)).scalar_one() == 3


def test_auto_resolve_high_characters_preserves_links_and_records_reason(engine):
    with engine.begin() as conn:
        conn.execute(
            models.tasks.update()
            .where(models.tasks.c.id == 1)
            .values(
                data={
                    "source": "touhouwiki_enrich",
                    "original_song_id": 10,
                    "wiki_character_names": ["Cirno"],
                }
            )
        )
        conn.execute(
            models.original_song_characters.update().values(confidence=ConfidenceLevel.HIGH)
        )
        before = wiki_review.list_original_characters(conn, 10)
        assert wiki_review.resolve_high_confidence_characters(conn, 1)
        assert wiki_review.list_original_characters(conn, 10) == before
    task = _task(engine, 1)
    assert task["status"] == TaskStatus.RESOLVED
    assert task["data"]["resolution_method"] == "existing_high_confidence"
    assert task["data"]["reviewed_character_ids"] == [2]
    with pytest.raises(ValueError, match="no longer open"), engine.begin() as conn:
        wiki_review.resolve_high_confidence_characters(conn, 1)


def test_auto_resolve_high_characters_leaves_medium_or_missing_evidence_open(engine):
    with engine.begin() as conn:
        assert not wiki_review.resolve_high_confidence_characters(conn, 1)
        conn.execute(
            models.original_song_characters.update().values(confidence=ConfidenceLevel.HIGH)
        )
        assert not wiki_review.resolve_high_confidence_characters(conn, 1)
    assert _task(engine, 1)["status"] == TaskStatus.OPEN


def test_add_local_character_can_resolve_missing_wiki_character(engine):
    with engine.begin() as conn:
        character_id = wiki_review.add_local_character(conn, "Five Magic Stones", first_work="EoSD")
        wiki_review.resolve_character_mapping(conn, 1, [character_id])
        row = (
            conn.execute(sa.select(models.characters).where(models.characters.c.id == character_id))
            .mappings()
            .one()
        )
        assert row["touhoudb_id"] is None
        assert row["name_romanized"] == "Five Magic Stones"
        assert row["first_appearance_work_id"] == 1
        assert wiki_review.list_original_characters(conn, 10)[0]["id"] == character_id


@pytest.mark.parametrize(
    "name,first_work,message",
    [
        ("Cirno", None, "already exists"),
        ("New character", "NOPE", "Unknown work"),
        (" ", None, "cannot be empty"),
    ],
)
def test_add_local_character_rejects_invalid_or_duplicate_entry(engine, name, first_work, message):
    with pytest.raises(ValueError, match=message), engine.begin() as conn:
        wiki_review.add_local_character(conn, name, first_work=first_work)
    with engine.connect() as conn:
        assert (
            conn.execute(sa.select(sa.func.count()).select_from(models.characters)).scalar_one()
            == 3
        )


def test_add_character_cli_prints_local_id_for_review(engine, monkeypatch):
    monkeypatch.setattr(db_cli, "get_engine", lambda: engine)
    result = CliRunner().invoke(
        db_cli.db, ["add-character", "--name", "Five Magic Stones", "--first-work", "EoSD"]
    )
    assert result.exit_code == 0, result.output
    assert "Added character #4: Five Magic Stones" in result.output
    assert "Edit characters" in result.output
    assert _task(engine, 1)["status"] == TaskStatus.OPEN


def test_add_character_cli_reports_duplicate_without_writing(engine, monkeypatch):
    monkeypatch.setattr(db_cli, "get_engine", lambda: engine)
    result = CliRunner().invoke(db_cli.db, ["add-character", "--name", "Cirno"])
    assert result.exit_code == 1
    assert "already exists as local ID 2" in result.output
