"""Review wiki-derived original-song metadata and character assignments."""

from __future__ import annotations

from typing import Any

import click
from rich.table import Table

from lotad.cli.tasks._shared import _get_data, console
from lotad.db.session import get_engine
from lotad.ingestion.touhouwiki_parser import normalize_japanese_title
from lotad.tasks import manager, wiki_review


def _show_source(data: dict[str, Any]) -> None:
    if data.get("wiki_sources"):
        for index, source in enumerate(data["wiki_sources"], 1):
            console.print(f"Source {index} — {source.get('work_short_name', '?')}", markup=False)
            _show_source(source)
        return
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


def _pick_page(
    rows: list[dict[str, Any]],
    *,
    title: str,
    works: bool = False,
) -> dict[str, Any] | None:
    """Use page-local choice numbers, never require database IDs."""
    if not rows:
        console.print("No matches. Try another search or browse by work.")
        return None
    page = 0
    size = 12
    while True:
        visible = rows[page * size : (page + 1) * size]
        table = Table(title=f"{title} — page {page + 1}/{(len(rows) + size - 1) // size}")
        for column in (
            ("Choice", "Work", "Name") if works else ("Choice", "Name", "Romanized", "Work")
        ):
            table.add_column(column)
        for number, row in enumerate(visible, 1):
            if works:
                table.add_row(str(number), row["work_short_name"] or "", row["work_name"])
            else:
                table.add_row(
                    str(number),
                    row["name"],
                    row["name_romanized"] or "",
                    row["work_short_name"] or row["work_name"],
                )
        console.print(table)
        prompt = "Choose a number, N next, P previous, Q back"
        if works:
            prompt += ", or a work abbreviation (e.g. UFO)"
        choice = click.prompt(prompt).strip()
        if choice.upper() == "Q":
            return None
        if choice.upper() == "N":
            if (page + 1) * size < len(rows):
                page += 1
            else:
                console.print("Already on the last page.")
            continue
        if choice.upper() == "P":
            if page > 0:
                page -= 1
            else:
                console.print("Already on the first page.")
            continue
        if works:
            matches = [
                row
                for row in rows
                if (row["work_short_name"] or "").casefold() == choice.casefold()
            ]
            if len(matches) == 1:
                return matches[0]
        if choice.isdigit() and 1 <= int(choice) <= len(visible):
            return visible[int(choice) - 1]
        console.print("Select a displayed choice or a navigation command.")


def _pick_older_original(rows: list[dict[str, Any]]) -> dict[str, Any] | None:
    console.print(
        "Works include games, music CDs, and books. Games use series order when available; "
        "otherwise we compare release years. "
        "Same-year works are included when only years can be compared; "
        "their release order is unknown. Unknown dates are excluded."
    )
    if not rows:
        console.print("No originals from eligible older or same-year works are available.")
        return None
    while True:
        query = click.prompt("Search a stored title, B browse by work, or Q back").strip()
        if query.upper() == "Q":
            return None
        if query.upper() == "B":
            works = {row["work_id"]: row for row in rows}
            work = _pick_page(
                sorted(works.values(), key=lambda row: row["work_name"]),
                title="Older works",
                works=True,
            )
            if work is None:
                continue
            choices = [row for row in rows if row["work_id"] == work["work_id"]]
            selected = _pick_page(
                choices, title=f"Originals in {work['work_short_name'] or work['work_name']}"
            )
        else:
            query = normalize_japanese_title(query).casefold()
            if not query:
                continue
            choices = [
                row
                for row in rows
                if any(
                    query in normalize_japanese_title(row[key] or "").casefold()
                    for key in ("name", "name_romanized")
                )
            ]
            selected = _pick_page(choices, title="Matching originals")
        if selected is not None:
            return selected


def _resolve_wiki_missing_theme(task_id: int, ctx: dict[str, Any]) -> None:
    data = _get_data(ctx["task"])
    work_id = data.get("work_id")
    if not isinstance(work_id, int):
        raise click.ClickException("This task has no work ID")
    engine = get_engine()
    _show_source(data)
    while True:
        console.print(
            "[S] Pick original (same work)  [O] Pick original (older work)  [D] Dismiss  [Q] Quit"
        )
        choice = click.prompt(
            "Choice", type=click.Choice(["S", "O", "D", "Q"], case_sensitive=False), default="Q"
        ).upper()
        if choice == "Q":
            return
        if choice == "D":
            with engine.begin() as conn:
                manager.dismiss_task(conn, task_id)
            return
        canonical = choice == "O"
        if canonical:
            with engine.connect() as conn:
                older = wiki_review.list_older_work_originals(conn, work_id)
            original = _pick_older_original(older)
            if original is None:
                continue
        else:
            with engine.connect() as conn:
                originals = wiki_review.list_work_originals(conn, work_id)
            table = Table(title=f"Originals in {data.get('work_short_name', work_id)}")
            for column in ("Local ID", "Name", "Stage", "Boss"):
                table.add_column(column)
            for row in originals:
                table.add_row(str(row["id"]), row["name"], str(row["stage"]), str(row["is_boss"]))
            console.print(table)
            if not originals:
                console.print(
                    "No originals are available for this work. "
                    "Backfill the catalog or choose an older work."
                )
                continue
            selected = click.prompt(
                "Local original song ID (shown above), or Q back",
                type=click.Choice(
                    [str(row["id"]) for row in originals] + ["Q"], case_sensitive=False
                ),
            )
            if selected.upper() == "Q":
                continue
            original = next(row for row in originals if row["id"] == int(selected))
            # Missing classification already preserves metadata. Otherwise make
            # arrangements of a same-work original an explicit choice too.
            if data.get("stage") is not None:
                console.print(
                    "[A] Apply wiki stage/boss metadata  "
                    "[P] Preserve original metadata (arrangement)"
                )
                canonical = (
                    click.prompt(
                        "Metadata", type=click.Choice(["A", "P"], case_sensitive=False), default="A"
                    ).upper()
                    == "P"
                )
        preserve = canonical or (
            (data.get("metadata_needs_review") is True or data.get("character_only") is True)
            and data.get("stage") is None
        )
        if preserve:
            classification = (
                "Canonical mapping"
                if canonical
                else "Source provides a character association only"
                if data.get("character_only")
                else "Source stage classification is unavailable"
            )
            metadata_preview = (
                f"{classification}; keep existing stage={original['stage']} "
                f"and is_boss={original['is_boss']}."
            )
        else:
            metadata_preview = f"Set stage={data.get('stage')} and is_boss={data.get('is_boss')}."
        console.print(
            f"Match to {original['name']!r} "
            f"({original.get('work_short_name') or data.get('work_short_name', work_id)}). "
            f"{metadata_preview} Character review is queued only for missing, conflicting, "
            "or lower-confidence assignments.",
            markup=False,
        )
        if not click.confirm("Save this match and resolve the task?", default=False):
            return
        try:
            with engine.begin() as conn:
                wiki_review.resolve_missing_theme(
                    conn, task_id, original["id"], canonical=canonical
                )
        except ValueError as exc:
            raise click.ClickException(str(exc)) from None
        console.print(
            f"[green]Task #{task_id} resolved. Wiki enrichment will reuse this match.[/green]"
        )
        return
