"""Review YouTube PV additions and explicitly publish confirmed edits."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import click
import httpx
from rich.console import Console
from rich.markup import escape

from lotad.cli.contrib._group import contrib
from lotad.config import get_settings
from lotad.contrib.candidate_finder import VideoLinkCandidate, find_candidates
from lotad.contrib.touhoudb_session import AuthenticationError, SessionNotLoaded, TouhouDBSession
from lotad.contrib.touhoudb_writer import (
    PVAlreadyPresent,
    SongChanged,
    TouhouDBWriter,
    build_youtube_pv_edit,
)
from lotad.db.session import get_engine

console = Console()
_UPDATE_NOTES = "Added YouTube PV from LOTAD after manual review."


@contrib.command("add-videos")
@click.option(
    "--limit",
    "-n",
    type=click.IntRange(min=1),
    default=None,
    help="Inspect at most N local candidates.",
)
@click.option(
    "--dry-run", is_flag=True, help="Preview live eligibility without publishing (the default)."
)
@click.option(
    "--apply",
    "apply_edits",
    is_flag=True,
    help="Review each eligible edit and confirm before publishing it immediately.",
)
def add_videos_cmd(limit: int | None, dry_run: bool, apply_edits: bool) -> None:
    """Preview PV additions against TouhouDB; --apply enables individual confirmation.

    Publishing requires a saved login and is immediately visible on TouhouDB.
    Each song's existing entry status is preserved.
    """
    if dry_run and apply_edits:
        raise click.UsageError("Choose either --dry-run or --apply")
    asyncio.run(_run_add_videos(limit=limit, apply_edits=apply_edits))


async def _run_add_videos(*, limit: int | None, apply_edits: bool) -> None:
    settings = get_settings()
    engine = get_engine()
    with engine.connect() as conn:
        candidates = find_candidates(conn, limit=limit)
    if not candidates:
        console.print("[yellow]No candidates found.[/yellow]")
        return

    console.print(f"Found {len(candidates)} candidate(s). Checking live TouhouDB entries.")
    if not apply_edits:
        console.print(
            "[cyan]Preview only. Use --apply to review and confirm each live edit.[/cyan]"
        )
    submitted: list[VideoLinkCandidate] = []
    previewed: list[VideoLinkCandidate] = []
    skipped: list[tuple[VideoLinkCandidate, str]] = []
    failed: list[tuple[VideoLinkCandidate, str]] = []
    attempted = 0

    async with TouhouDBSession.from_settings(settings) as session:
        if apply_edits:
            try:
                session.load(Path(settings.touhoudb_session_path))
                await session.verify()
            except (SessionNotLoaded, AuthenticationError, httpx.HTTPError) as exc:
                raise click.ClickException(str(exc)) from None
        writer = TouhouDBWriter(session)
        for index, candidate in enumerate(candidates, start=1):
            attempted = index
            try:
                original = await writer.get_song_for_edit(candidate.touhoudb_id)
                updated = _build_edit(original, candidate, "Reprint")
                _print_edit(original, updated, candidate, index, len(candidates))
                if not apply_edits:
                    previewed.append(candidate)
                    continue
                pv_type = click.prompt(
                    "PV type (choose Original only for a verified artist upload)",
                    type=click.Choice(["Reprint", "Original"]),
                    default="Reprint",
                )
                updated = _build_edit(original, candidate, pv_type)
                if not click.confirm(f"Publish this {pv_type} PV to TouhouDB now?", default=False):
                    skipped.append((candidate, "declined"))
                    continue
                await writer.submit_song_edit(
                    updated,
                    update_notes=_UPDATE_NOTES,
                    expected_contract=original,
                )
                submitted.append(candidate)
            except PVAlreadyPresent as exc:
                skipped.append(
                    (candidate, f"YouTube PV already present: {exc.existing_video_ids!r}")
                )
            except AuthenticationError:
                failed.append((candidate, "Session expired; run lotad contrib login again"))
                break
            except httpx.HTTPStatusError as exc:
                failed.append(
                    (candidate, f"HTTP {exc.response.status_code}; check the entry before retrying")
                )
                if exc.response.status_code == 429:
                    console.print("[yellow]Rate limited; stopping this run.[/yellow]")
                    break
            except httpx.RequestError:
                failed.append((candidate, "Network failure; check the entry before retrying"))
                break
            except (SongChanged, ValueError) as exc:
                failed.append((candidate, str(exc)))
            except click.Abort:
                failed.append((candidate, "Review interrupted"))
                break

    console.print(
        f"\npreviewed={len(previewed)} submitted={len(submitted)} "
        f"skipped={len(skipped)} failed={len(failed)} unattempted={len(candidates) - attempted}"
    )
    for label, entries in (("Skipped", skipped), ("Failed", failed)):
        for candidate, reason in entries:
            console.print(f"{label} S/{candidate.touhoudb_id}: {reason}", markup=False)
    if failed:
        raise click.exceptions.Exit(1)


def _build_edit(
    original: dict[str, Any],
    candidate: VideoLinkCandidate,
    pv_type: str,
) -> dict[str, Any]:
    return build_youtube_pv_edit(
        original,
        video_id=candidate.video_id,
        video_url=candidate.video_url,
        channel_name=candidate.channel_name,
        video_title=candidate.video_title,
        video_length_seconds=candidate.video_duration_seconds,
        pv_type=pv_type,
    )


def _print_edit(
    original: dict[str, Any],
    updated: dict[str, Any],
    candidate: VideoLinkCandidate,
    index: int,
    total: int,
) -> None:
    names = ", ".join(str(name["value"]) for name in original.get("names", []) if name.get("value"))
    title = names or str(original.get("name", candidate.song_title))
    console.rule(f"[{index}/{total}] S/{candidate.touhoudb_id}")
    console.print(f"Song: {escape(title)}")
    console.print(f"https://touhoudb.com/S/{candidate.touhoudb_id}")
    console.print(f"Video: {escape(candidate.video_title or candidate.video_id)}")
    console.print(candidate.video_url, markup=False)
    console.print(
        f"Channel: {escape(candidate.channel_name or 'Unknown')} "
        f"({escape(candidate.channel_id or 'Unknown')})"
    )
    console.print(
        f"PV type: {updated['pvs'][-1]['pvType']}; length: {updated['pvs'][-1]['length']}s"
    )
    console.print(
        f"Entry status stays {original['status']}; other fields are preserved.", markup=False
    )
    console.print(f"Edit note: {_UPDATE_NOTES}")
