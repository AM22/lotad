"""Read and resolve wiki enrichment tasks inside caller-owned transactions."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import sqlalchemy as sa
from sqlalchemy import Connection
from sqlalchemy.dialects.postgresql import insert as pg_insert

from lotad.db.models import (
    ConfidenceLevel,
    TaskStatus,
    TaskType,
    characters,
    original_song_characters,
    original_songs,
    tasks,
    works,
)
from lotad.ingestion.wiki_enrichment import (
    create_review_character_mapping_task,
    has_reviewed_character_mapping,
    match_character_by_name,
    update_original_song_stage_boss,
)


def list_characters(conn: Connection) -> list[dict[str, Any]]:
    """Return selectable characters with their local IDs."""
    rows = (
        conn.execute(
            sa.select(characters.c.id, characters.c.name, characters.c.name_romanized).order_by(
                characters.c.name_romanized, characters.c.id
            )
        )
        .mappings()
        .all()
    )
    return [dict(row) for row in rows]


def add_local_character(
    conn: Connection,
    name: str,
    *,
    romanized_name: str | None = None,
    first_work: str | None = None,
) -> int:
    """Add a missing local character without requiring a TouhouDB artist entry."""
    name = name.strip()
    romanized_name = (romanized_name or name).strip()
    if not name or not romanized_name:
        raise ValueError("Character names cannot be empty")
    existing = match_character_by_name(romanized_name, conn)
    if existing is None:
        existing = conn.execute(
            sa.select(characters.c.id).where(sa.func.lower(characters.c.name) == name.lower())
        ).scalar_one_or_none()
    if existing is not None:
        raise ValueError(f"Character already exists as local ID {existing}")
    work_id = None
    if first_work:
        work_id = conn.execute(
            sa.select(works.c.id).where(sa.func.lower(works.c.short_name) == first_work.lower())
        ).scalar_one_or_none()
        if work_id is None:
            raise ValueError(f"Unknown work abbreviation: {first_work!r}")
    return conn.execute(
        characters.insert()
        .values(name=name, name_romanized=romanized_name, first_appearance_work_id=work_id)
        .returning(characters.c.id)
    ).scalar_one()


def list_original_characters(conn: Connection, original_song_id: int) -> list[dict[str, Any]]:
    """Return the current character links and confidence for an original."""
    rows = (
        conn.execute(
            sa.select(
                characters.c.id,
                characters.c.name,
                characters.c.name_romanized,
                original_song_characters.c.confidence,
            )
            .join(
                original_song_characters, original_song_characters.c.character_id == characters.c.id
            )
            .where(original_song_characters.c.original_song_id == original_song_id)
            .order_by(characters.c.id)
        )
        .mappings()
        .all()
    )
    return [dict(row) for row in rows]


def list_work_originals(conn: Connection, work_id: int) -> list[dict[str, Any]]:
    """Return catalog originals available for matching within one work."""
    return [
        dict(row)
        for row in conn.execute(
            sa.select(original_songs)
            .where(original_songs.c.work_id == work_id)
            .order_by(original_songs.c.id)
        )
        .mappings()
        .all()
    ]


def is_older_work(candidate: dict[str, Any], source: dict[str, Any]) -> bool:
    """Prefer game series order; otherwise allow works from the same or an earlier year.

    Unknown dates are excluded; year-only comparisons cannot order same-year releases.
    """
    if candidate["id"] == source["id"]:
        return False
    if (
        candidate["media_type"] == source["media_type"] == "GAME"
        and candidate["canonical_order"] is not None
        and source["canonical_order"] is not None
    ):
        return candidate["canonical_order"] < source["canonical_order"]
    return (
        candidate["release_year"] is not None
        and source["release_year"] is not None
        and candidate["release_year"] <= source["release_year"]
    )


def list_older_work_originals(conn: Connection, work_id: int) -> list[dict[str, Any]]:
    catalog = {row["id"]: dict(row) for row in conn.execute(sa.select(works)).mappings()}
    source = catalog.get(work_id)
    if source is None:
        raise ValueError("The task's work no longer exists")
    older = {key: value for key, value in catalog.items() if is_older_work(value, source)}
    return [
        {
            **dict(row),
            "work_name": older[row["work_id"]]["name"],
            "work_short_name": older[row["work_id"]]["short_name"],
        }
        for row in conn.execute(
            sa.select(original_songs)
            .where(original_songs.c.work_id.in_(older))
            .order_by(original_songs.c.name, original_songs.c.id)
        ).mappings()
    ]


def get_original(conn: Connection, original_song_id: int) -> dict[str, Any] | None:
    row = (
        conn.execute(sa.select(original_songs).where(original_songs.c.id == original_song_id))
        .mappings()
        .one_or_none()
    )
    return dict(row) if row is not None else None


def _get_wiki_task(conn: Connection, task_id: int, task_type: TaskType) -> dict[str, Any]:
    row = (
        conn.execute(sa.select(tasks).where(tasks.c.id == task_id).with_for_update())
        .mappings()
        .one_or_none()
    )
    if row is None or row["task_type"] != task_type:
        raise ValueError(f"Task {task_id} is not a {task_type} task")
    if row["status"] not in {TaskStatus.OPEN, TaskStatus.IN_PROGRESS}:
        raise ValueError(f"Task {task_id} is no longer open")
    data = row["data"]
    if not isinstance(data, dict) or data.get("source") != "touhouwiki_enrich":
        raise ValueError(f"Task {task_id} is not a wiki enrichment task")
    return dict(data)


def _finish_task(conn: Connection, task_id: int, data: dict[str, Any]) -> None:
    conn.execute(
        tasks.update()
        .where(tasks.c.id == task_id)
        .values(
            data=data,
            status=TaskStatus.RESOLVED,
            resolved_at=datetime.now(UTC),
        )
    )


def resolve_character_mapping(conn: Connection, task_id: int, character_ids: list[int]) -> None:
    """Replace an original's character set with a confirmed HIGH-confidence selection."""
    data = _get_wiki_task(conn, task_id, TaskType.REVIEW_CHARACTER_MAPPING)
    original_song_id = data.get("original_song_id")
    if not isinstance(original_song_id, int) or get_original(conn, original_song_id) is None:
        raise ValueError("The task's original song no longer exists")
    selected = sorted(set(character_ids))
    valid = {
        row["id"]
        for row in conn.execute(sa.select(characters.c.id).where(characters.c.id.in_(selected)))
        .mappings()
        .all()
    }
    if valid != set(selected):
        raise ValueError(f"Unknown character IDs: {sorted(set(selected) - valid)!r}")

    conn.execute(
        original_song_characters.delete().where(
            original_song_characters.c.original_song_id == original_song_id,
            original_song_characters.c.character_id.not_in(selected),
        )
    )
    for character_id in selected:
        conn.execute(
            pg_insert(original_song_characters)
            .values(
                original_song_id=original_song_id,
                character_id=character_id,
                confidence=ConfidenceLevel.HIGH,
            )
            .on_conflict_do_update(
                index_elements=["original_song_id", "character_id"],
                set_={"confidence": ConfidenceLevel.HIGH},
            )
        )
    data.update(resolution_action="confirm_characters", reviewed_character_ids=selected)
    _finish_task(conn, task_id, data)


def _character_evidence(data: dict[str, Any]) -> tuple[set[str], bool]:
    names: set[str] = set()
    incomplete = False
    for source in [data, *data.get("wiki_sources", [])]:
        names.update(source.get("wiki_character_names") or [])
        names.update(source.get("spell_card_owners") or [])
        if source.get("wiki_character_name"):
            names.add(source["wiki_character_name"])
        incomplete |= bool(
            source.get("unresolved_character_names") or source.get("spell_card_page_missing")
        )
    return names, incomplete


def matching_high_confidence_characters(
    conn: Connection, original_song_id: int, data: dict[str, Any]
) -> list[int] | None:
    """Return an existing HIGH set only when it covers all available source evidence."""
    current = list_original_characters(conn, original_song_id)
    if not current or any(row["confidence"] != ConfidenceLevel.HIGH for row in current):
        return None
    names, incomplete = _character_evidence(data)
    if incomplete:
        return None
    selected = {row["id"] for row in current}
    if any(match_character_by_name(name, conn) not in selected for name in names):
        return None
    return sorted(selected)


def character_review_required(
    conn: Connection, original_song_id: int, data: dict[str, Any]
) -> bool:
    if has_reviewed_character_mapping(original_song_id, conn):
        return False
    if matching_high_confidence_characters(conn, original_song_id, data) is not None:
        return False
    names, incomplete = _character_evidence(data)
    # An empty set with no proposed characters gives the reviewer nothing to decide.
    return bool(names or incomplete or list_original_characters(conn, original_song_id))


def resolve_high_confidence_characters(conn: Connection, task_id: int) -> bool:
    """Resolve a redundant review without changing any character links."""
    data = _get_wiki_task(conn, task_id, TaskType.REVIEW_CHARACTER_MAPPING)
    original_song_id = data.get("original_song_id")
    if not isinstance(original_song_id, int):
        return False
    conn.execute(
        sa.select(original_songs.c.id)
        .where(original_songs.c.id == original_song_id)
        .with_for_update()
    )
    selected = matching_high_confidence_characters(conn, original_song_id, data)
    if selected is None:
        return False
    data.update(
        resolution_action="confirm_characters",
        resolution_method="existing_high_confidence",
        reviewed_character_ids=selected,
    )
    _finish_task(conn, task_id, data)
    return True


def resolve_missing_theme(
    conn: Connection,
    task_id: int,
    original_song_id: int,
    *,
    canonical: bool = False,
) -> None:
    """Apply a wiki-to-catalog match and queue only actionable character reviews."""
    data = _get_wiki_task(conn, task_id, TaskType.FILL_MISSING_INFO)
    original = get_original(conn, original_song_id)
    if original is None:
        raise ValueError("The selected original no longer exists")
    if original["work_id"] != data.get("work_id"):
        if not canonical:
            raise ValueError("Select an original from the task's work or use canonical matching")
        eligible = list_older_work_originals(conn, data["work_id"])
        if original_song_id not in {row["id"] for row in eligible}:
            raise ValueError("Select an original from an eligible older or same-year work")
    stage, is_boss = data.get("stage"), data.get("is_boss")
    if canonical:
        data["resolution_preserved_metadata"] = True
        data["resolution_match_kind"] = "canonical"
    elif (
        data.get("metadata_needs_review") is True or data.get("character_only") is True
    ) and stage is None:
        # The wizard previews keeping classification for special source categories.
        data["resolution_preserved_metadata"] = True
    else:
        if type(stage) is not int or not 0 <= stage <= 9 or not isinstance(is_boss, bool):
            raise ValueError(
                "The task has invalid stage or boss metadata; leave it open for inspection"
            )
        update_original_song_stage_boss(original_song_id, stage, is_boss, conn)
    if character_review_required(conn, original_song_id, data):
        review_data = {
            **data,
            "original_song_id": original_song_id,
            "note": "Theme matched manually. Confirm the associated characters.",
        }
        create_review_character_mapping_task(
            title=f"Review characters for {original['name']!r}",
            data=review_data,
            conn=conn,
        )
    data.update(resolution_action="match_original", resolved_original_song_id=original_song_id)
    _finish_task(conn, task_id, data)
