from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from lotad.db.models import ConfidenceLevel
from lotad.ingestion.wiki_enrichment import (
    create_fill_missing_info_task,
    create_review_character_mapping_task,
    link_character_to_original,
    update_original_song_stage_boss,
)


@pytest.mark.parametrize(
    "stage,boss,expected", [(None, False, (True, True)), (5, True, (False, False))]
)
def test_update_original_song_stage_boss_dry_run_only_reads(stage, boss, expected):
    conn = MagicMock()
    conn.execute.return_value.one.return_value = SimpleNamespace(stage=stage, is_boss=boss)
    assert update_original_song_stage_boss(1, 5, True, conn, dry_run=True) == expected
    assert all(call.args[0].is_select for call in conn.execute.call_args_list)


@pytest.mark.parametrize(
    "existing,requested,expected",
    [
        (None, ConfidenceLevel.HIGH, "inserted"),
        (ConfidenceLevel.MEDIUM, ConfidenceLevel.HIGH, "upgraded"),
        (ConfidenceLevel.HIGH, ConfidenceLevel.HIGH, "unchanged"),
        (ConfidenceLevel.HIGH, ConfidenceLevel.MEDIUM, "unchanged"),
    ],
)
def test_link_character_to_original_dry_run_predicts_without_writes(
    monkeypatch, existing, requested, expected
):
    monkeypatch.setattr(
        "lotad.ingestion.wiki_enrichment.has_reviewed_character_mapping", lambda *args: False
    )
    conn = MagicMock()
    conn.execute.return_value.one_or_none.return_value = (
        SimpleNamespace(confidence=existing) if existing is not None else None
    )
    assert link_character_to_original(1, 2, requested, conn, dry_run=True) == expected
    assert all(call.args[0].is_select for call in conn.execute.call_args_list)


@pytest.mark.parametrize("existing", [None, (42,)])
@pytest.mark.parametrize(
    "create,data",
    [
        (create_review_character_mapping_task, {"original_song_id": 1}),
        (create_fill_missing_info_task, {"work_id": 1, "japanese_title": "月時計"}),
    ],
)
def test_create_task_dry_run_honors_dedup_without_writes(create, data, existing):
    conn = MagicMock()
    conn.execute.return_value.first.return_value = existing
    assert create(title="Review", data=data, conn=conn, dry_run=True) == (existing is None)
    assert all(call.args[0].is_select for call in conn.execute.call_args_list)


@pytest.mark.parametrize(
    "wiki_name,expected",
    [
        ("Mai (PC-98)", 737),
        ("Mai Teireida", 435),
        ("Eiki Shiki, Yamaxanadu", 172),
        ("Chimi Houjuu", 794),
        ("Izayoi Sakuya", 7),
        ("Mai (unknown)", None),
    ],
)
def test_character_matching_uses_catalog_aliases(wiki_name, expected):
    from lotad.ingestion.wiki_enrichment import match_character_by_name

    conn = MagicMock()
    conn.execute.return_value.fetchall.return_value = [
        SimpleNamespace(id=435, name_romanized="Mai Teireida", other_names=None),
        SimpleNamespace(id=737, name_romanized="Mai", other_names=["舞", "Mai (PC-98)"]),
        SimpleNamespace(
            id=172,
            name_romanized="Shikieiki Yamaxanadu",
            other_names=["Eiki Shiki", "Yamaxanadu", "Eiki Shiki, Yamaxanadu"],
        ),
        SimpleNamespace(id=794, name_romanized="Chimi Houju", other_names=["Chimi Houjuu"]),
        SimpleNamespace(id=7, name_romanized="Sakuya Izayoi", other_names=None),
    ]
    assert match_character_by_name(wiki_name, conn) == expected


def test_wiki_name_requires_a_catalog_alias():
    from lotad.ingestion.wiki_enrichment import match_character_by_name

    conn = MagicMock()
    conn.execute.return_value.fetchall.return_value = [
        SimpleNamespace(id=737, name_romanized="Mai", other_names=["舞"]),
    ]
    assert match_character_by_name("Mai (PC-98)", conn) is None
