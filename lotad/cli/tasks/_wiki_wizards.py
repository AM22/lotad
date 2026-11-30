"""Review wiki-derived original-song metadata and character assignments."""

from __future__ import annotations

from typing import Any

import click
from rich.table import Table

from lotad.cli.tasks._shared import _get_data, console
from lotad.db.session import get_engine
from lotad.tasks import manager, wiki_review


def _show_source(data: dict[str, Any]) -> None:
    console.print(f"Wiki theme: {data.get('japanese_title', '?')}", markup=False)
    console.print(f"Heading: {data.get('wiki_heading', '?')}", markup=False)
    if data.get("wiki_slug"):
        page = data.get("wiki_page", f"{data['wiki_slug']}/Music")
        console.print(f"https://en.touhouwiki.net/wiki/{page}", markup=False)
    if data.get("wiki_character_names"):
        console.print(
            f"Heading characters: {', '.join(data['wiki_character_names'])}", markup=False
        )
    elif data.get("wiki_character_name"):
        console.print(f"Heading character: {data['wiki_character_name']}", markup=False)
    if data.get("unresolved_character_names"):
        console.print(
            f"Unmatched wiki names: {', '.join(data['unresolved_character_names'])}", markup=False
        )
    if data.get("spell_card_page_missing"):
        console.print(
            "[yellow]Spell-card page was missing or route sources were incomplete; "
            "no owners were applied.[/yellow]"
        )
    elif "spell_card_owners" in data:
        console.print(
            f"Spell-card owners: {', '.join(data['spell_card_owners']) or '(none)'}", markup=False
        )
    if data.get("note"):
        console.print(str(data["note"]), markup=False)


def _show_characters(rows: list[dict[str, Any]], *, title: str) -> None:
    table = Table(title=title)
    for column in ("Local ID", "Character", "Confidence"):
        table.add_column(column)
    for row in rows:
        table.add_row(
            str(row["id"]), row["name_romanized"] or row["name"], str(row.get("confidence", ""))
        )
    console.print(table)


def _prompt_character_ids(catalog: list[dict[str, Any]]) -> list[int] | None:
    valid_ids = {row["id"] for row in catalog}
    while True:
        raw = click.prompt(
            "Character IDs (comma-separated), 'none' for no characters, or Q to quit"
        )
        if raw.strip().lower() == "q":
            return None
        if raw.strip().lower() == "none":
            return []
        try:
            selected = sorted({int(part.strip()) for part in raw.split(",")})
        except ValueError:
            console.print("[red]Enter local character IDs separated by commas.[/red]")
            continue
        unknown = set(selected) - valid_ids
        if unknown:
            console.print(f"[red]Unknown character IDs: {sorted(unknown)!r}[/red]")
            continue
        return selected


def _resolve_wiki_character_mapping(task_id: int, ctx: dict[str, Any]) -> None:
    data = _get_data(ctx["task"])
    original_song_id = data.get("original_song_id")
    if not isinstance(original_song_id, int):
        raise click.ClickException("This task has no original song ID")
    engine = get_engine()
    with engine.connect() as conn:
        original = wiki_review.get_original(conn, original_song_id)
        current = wiki_review.list_original_characters(conn, original_song_id)
        catalog = wiki_review.list_characters(conn)
    if original is None:
        raise click.ClickException("The original song no longer exists; the task was left open")
    console.print(
        f"Review characters for original #{original_song_id}: {original['name']}", markup=False
    )
    _show_source(data)
    _show_characters(current, title="Current assignments")
    console.print("[C] Confirm current characters  [E] Edit characters  [D] Dismiss  [Q] Quit")
    choice = click.prompt(
        "Choice", type=click.Choice(["C", "E", "D", "Q"], case_sensitive=False), default="Q"
    ).upper()
    if choice == "Q":
        return
    if choice == "D":
        with engine.begin() as conn:
            manager.dismiss_task(conn, task_id)
        return
    if choice == "E":
        _show_characters(catalog, title="Available characters")
        selected = _prompt_character_ids(catalog)
        if selected is None:
            return
    else:
        selected = [row["id"] for row in current]
    _show_characters([row for row in catalog if row["id"] in selected], title="Characters to keep")
    if not selected:
        console.print("[yellow]This will leave the original with no character links.[/yellow]")
    console.print("Other character links will be removed. Kept links will be HIGH confidence.")
    if not click.confirm("Save this character set and resolve the task?", default=False):
        return
    try:
        with engine.begin() as conn:
            wiki_review.resolve_character_mapping(conn, task_id, selected)
    except ValueError as exc:
        raise click.ClickException(str(exc)) from None
    console.print(
        f"[green]Task #{task_id} resolved. Wiki enrichment will preserve this selection.[/green]"
    )


def _resolve_wiki_missing_theme(task_id: int, ctx: dict[str, Any]) -> None:
    data = _get_data(ctx["task"])
    work_id = data.get("work_id")
    if not isinstance(work_id, int):
        raise click.ClickException("This task has no work ID")
    engine = get_engine()
    _show_source(data)
    with engine.connect() as conn:
        originals = wiki_review.list_work_originals(conn, work_id)
    table = Table(title=f"Originals in {data.get('work_short_name', work_id)}")
    for column in ("Local ID", "Name", "Stage", "Boss"):
        table.add_column(column)
    for row in originals:
        table.add_row(str(row["id"]), row["name"], str(row["stage"]), str(row["is_boss"]))
    console.print(table)
    console.print(
        "If the theme is absent from the catalog, backfill the original before resolving."
    )
    console.print("[M] Match an existing original  [D] Dismiss  [Q] Quit")
    choice = click.prompt(
        "Choice", type=click.Choice(["M", "D", "Q"], case_sensitive=False), default="Q"
    ).upper()
    if choice == "Q":
        return
    if choice == "D":
        with engine.begin() as conn:
            manager.dismiss_task(conn, task_id)
        return
    if not originals:
        console.print("[yellow]No originals are available for this work; task left open.[/yellow]")
        return
    selected = click.prompt(
        "Local original song ID", type=click.Choice([str(row["id"]) for row in originals])
    )
    original = next(row for row in originals if row["id"] == int(selected))
    if (
        data.get("metadata_needs_review") is True or data.get("character_only") is True
    ) and data.get("stage") is None:
        classification = (
            "Source provides a character association only"
            if data.get("character_only")
            else "Source stage classification is unavailable"
        )
        metadata_preview = (
            f"{classification}; keep existing "
            f"stage={original['stage']} and is_boss={original['is_boss']}."
        )
    else:
        metadata_preview = f"Set stage={data.get('stage')} and is_boss={data.get('is_boss')}."
    console.print(
        f"Match to {original['name']!r}. {metadata_preview} "
        "Character review will be queued unless already confirmed.",
        markup=False,
    )
    if not click.confirm("Save this match and resolve the task?", default=False):
        return
    try:
        with engine.begin() as conn:
            wiki_review.resolve_missing_theme(conn, task_id, int(selected))
    except ValueError as exc:
        raise click.ClickException(str(exc)) from None
    console.print(
        f"[green]Task #{task_id} resolved. Wiki enrichment will reuse this match.[/green]"
    )
