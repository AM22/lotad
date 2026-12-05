"""Preview or apply lyricist recovery using only stored descriptions and artists."""

from __future__ import annotations

import click
import sqlalchemy as sa
from rich.table import Table
from rich.text import Text

from lotad.cli.tasks._group import tasks
from lotad.cli.tasks._shared import console
from lotad.db.models import TaskStatus, TaskType
from lotad.db.models import tasks as task_table
from lotad.db.session import get_engine
from lotad.ingestion.lyricist_recovery import load_artist_lookup, recover_lyricist


@tasks.command("recover-lyricists")
@click.option("--id", "task_id", type=int, help="Process a specific missing-lyricist task.")
@click.option("--limit", type=click.IntRange(min=1), help="Maximum tasks, oldest first.")
@click.option("--apply", "apply_changes", is_flag=True, help="Save credits and task decisions.")
def recover_lyricists(task_id: int | None, limit: int | None, apply_changes: bool) -> None:
    """Recover existing artists from explicit credits. Defaults to a read-only preview."""
    engine = get_engine()
    with engine.connect() as conn:
        query = sa.select(task_table).where(task_table.c.task_type == TaskType.MISSING_LYRICIST)
        if task_id is None:
            query = query.where(task_table.c.status == TaskStatus.OPEN)
        else:
            query = query.where(task_table.c.id == task_id)
        query = query.order_by(task_table.c.created_at, task_table.c.id)
        if limit:
            query = query.limit(limit)
        selected = conn.execute(query).mappings().all()
        lookup = load_artist_lookup(conn) if selected else {}
    if not selected:
        console.print("No matching missing-lyricist tasks.")
        return
    table = Table(title="Lyricist recovery" if apply_changes else "Lyricist recovery preview")
    for name in ("Task", "Song", "Result", "Parsed credits"):
        table.add_column(name)
    for task in selected:
        with engine.connect() as conn, conn.begin():
            if not apply_changes and conn.dialect.name == "postgresql":
                conn.execute(sa.text("SET TRANSACTION READ ONLY"))
            current = (
                conn.execute(sa.select(task_table).where(task_table.c.id == task["id"]))
                .mappings()
                .one()
            )
            if current["status"] not in (TaskStatus.OPEN, TaskStatus.IN_PROGRESS):
                table.add_row(
                    str(task["id"]), str(current["related_song_id"]), "already closed", ""
                )
                continue
            if current["related_song_id"] is None:
                table.add_row(str(task["id"]), "—", "missing song", "")
                continue
            result = recover_lyricist(
                conn,
                current["related_song_id"],
                apply=apply_changes,
                artist_lookup=lookup,
            )
            table.add_row(
                str(task["id"]),
                str(current["related_song_id"]),
                result.status,
                Text("; ".join(f"{c['name']} ({c['match_status']})" for c in result.candidates)),
            )
    console.print(table)
    if not apply_changes:
        console.print("Preview only. Use --apply to save recovered credits and task evidence.")
