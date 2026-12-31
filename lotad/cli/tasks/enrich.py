"""tasks enrich command — LLM matching for INGEST_FAILED tasks."""

from __future__ import annotations

import asyncio
import traceback
from typing import Any

import click
import sqlalchemy as sa
from rich.markup import escape
from sqlalchemy import Connection

from lotad.agents.ingestion_backend import ingestion_extractor
from lotad.agents.openai_extractor import MetadataProviderError
from lotad.agents.shared_extraction import MatchResult, VideoType
from lotad.cli.tasks._group import tasks
from lotad.cli.tasks._shared import _CONFIDENCE_COLOR, _get_data, console
from lotad.config import get_settings
from lotad.db.models import TaskStatus, TaskType
from lotad.db.models import playlist_songs as ps_table
from lotad.db.models import youtube_videos as yt_table
from lotad.db.session import get_engine
from lotad.ingestion.pipeline import IngestPipeline
from lotad.ingestion.touhoudb_client import TouhouDBClient
from lotad.ingestion.youtube_client import PlaylistItem, YouTubeClient
from lotad.tasks import manager


@tasks.command("enrich")
@click.option(
    "--id",
    "task_id",
    default=None,
    type=click.IntRange(min=1),
    help="Enrich a specific open task ID.",
)
@click.option(
    "--all",
    "enrich_all",
    is_flag=True,
    default=False,
    help="Select open unenriched INGEST_FAILED tasks (default limit: 50).",
)
@click.option(
    "--reenrich",
    is_flag=True,
    default=False,
    help="Also select already-enriched tasks and prior failures. Implies --all; open tasks only.",
)
@click.option(
    "--dry-run",
    is_flag=True,
    default=False,
    help="Show selected inputs without API calls or writes.",
)
@click.option(
    "--limit",
    default=None,
    type=click.IntRange(min=0),
    show_default=True,
    help="Max tasks (default: 50; 0 means no limit). Implies --all without --id.",
)
@click.option(
    "--verbose",
    "-v",
    is_flag=True,
    default=False,
    help="Show full exception class name and stack trace on errors.",
)
def tasks_enrich(
    task_id: int | None,
    enrich_all: bool,
    dry_run: bool,
    limit: int | None,
    verbose: bool,
    reenrich: bool,
) -> None:
    """Run LLM matching on INGEST_FAILED tasks to find TouhouDB matches."""
    # --limit alone implies --all (it already caps the scope)
    if task_id and enrich_all:
        raise click.UsageError("Use either --id or --all, not both.")
    if (limit is not None or reenrich) and not task_id:
        enrich_all = True
    if not task_id and not enrich_all:
        console.print("[yellow]Specify --id ID, --all, --reenrich, or --limit N.[/yellow]")
        raise click.Abort() from None
    asyncio.run(
        _run_enrich(
            task_id=task_id,
            enrich_all=enrich_all,
            dry_run=dry_run,
            limit=50 if limit is None else None if limit == 0 else limit,
            verbose=verbose,
            reenrich=reenrich,
        )
    )


def _identify_service(exc: Exception) -> str:
    """Return a short ALL-CAPS service label for an exception caught in the enrich loop.

    Checked in order:
    1. anthropic.APIError subclasses  → CLAUDE API
    2. URL on the request object      → TOUHOUDB or YOUTUBE API
    3. Module name heuristic          → best guess
    """
    if isinstance(exc, MetadataProviderError):
        return "OPENAI API"
    try:
        import anthropic as _anthropic

        if isinstance(exc, _anthropic.APIError):
            return "CLAUDE API"
    except ImportError:
        pass

    req = getattr(exc, "request", None)
    if req is not None:
        url = str(req.url).lower()
        if "touhoudb" in url or "vocadb" in url:
            return "TOUHOUDB"
        if "googleapis" in url or "youtube" in url:
            return "YOUTUBE API"
        if "anthropic" in url:
            return "CLAUDE API"
        if "api.openai.com" in url:
            return "OPENAI API"

    mod = type(exc).__module__ or ""
    if "anthropic" in mod:
        return "CLAUDE API"
    if "httpx" in mod:
        return "HTTP API"
    if "google" in mod or "youtube" in mod:
        return "YOUTUBE API"

    return type(exc).__module__.split(".")[0].upper() or "UNKNOWN"


def _video_for_task(conn: Connection, task: Any) -> Any | None:
    if task["related_video_id"] is None:
        return None
    return (
        conn.execute(sa.select(yt_table).where(yt_table.c.id == task["related_video_id"]))
        .mappings()
        .one_or_none()
    )


async def _fill_publication_dates(
    engine: sa.Engine, youtube: YouTubeClient, video_ids: list[int]
) -> None:
    """Fill missing video dates before enrichment, with no transaction held during API calls."""
    with engine.connect() as conn:
        missing = (
            conn.execute(
                sa.select(yt_table.c.id, yt_table.c.video_id).where(
                    yt_table.c.id.in_(video_ids), yt_table.c.published_at.is_(None)
                )
            )
            .mappings()
            .all()
        )
    if not missing:
        return
    dates = await asyncio.to_thread(
        youtube.get_video_publication_dates, [row["video_id"] for row in missing]
    )
    if not dates:
        return
    with engine.begin() as conn:
        for row in missing:
            published_at = dates.get(row["video_id"])
            if published_at is not None:
                conn.execute(
                    yt_table.update()
                    .where(yt_table.c.id == row["id"], yt_table.c.published_at.is_(None))
                    .values(published_at=published_at, updated_at=sa.func.now())
                )


def _enrichment_data(result: MatchResult) -> dict[str, Any]:
    # Replace both fields so a new review/stub/exclude cannot expose an older accepted match.
    return {
        "llm_match": result.model_dump(mode="json"),
        "llm_classification": result.classification.model_dump(mode="json"),
    }


def _can_auto_ingest(result: MatchResult) -> bool:
    return bool(
        result.confidence == "HIGH"
        and result.best_match
        and result.video_type == VideoType.SINGLE_SONG
        and (result.decision is None or result.decision.action == "match")
    )


async def _run_enrich(
    *,
    task_id: int | None,
    enrich_all: bool,
    dry_run: bool,
    limit: int | None,
    verbose: bool = False,
    reenrich: bool = False,
) -> None:
    settings = get_settings()
    engine = get_engine()

    with engine.connect() as conn:
        if task_id is not None:
            task_row = manager.get_task(conn, task_id)
            if task_row is None:
                console.print(f"[red]Task #{task_id} not found.[/red]")
                return
            if str(task_row["task_type"]) != TaskType.INGEST_FAILED:
                console.print(f"[red]Task #{task_id} is not an INGEST_FAILED task.[/red]")
                return
            if str(task_row["status"]) != TaskStatus.OPEN:
                console.print(f"[yellow]Task #{task_id} is not open; skipping enrichment.[/yellow]")
                return
            task_rows = [task_row]
        else:
            task_rows = manager.list_ingest_failed_for_enrichment(
                conn, limit=limit, reenrich=reenrich
            )

    if not task_rows:
        console.print("[green]No eligible open INGEST_FAILED tasks found.[/green]")
        return

    if not dry_run:
        key_present = (
            settings.openai_api_key
            if settings.ingestion_llm_backend == "openai_feedback"
            else settings.anthropic_api_key
        )
        if not key_present:
            key_name = (
                "OPENAI_API_KEY"
                if settings.ingestion_llm_backend == "openai_feedback"
                else "ANTHROPIC_API_KEY"
            )
            raise click.ClickException(
                f"{key_name} is required for {settings.ingestion_llm_backend}"
            )

    total = len(task_rows)
    console.print(f"Enriching {total} INGEST_FAILED task(s)...\n")

    if dry_run:
        # Input preview must not even construct provider/YouTube clients or open HTTP caches.
        with engine.connect() as conn:
            for task in task_rows:
                video = _video_for_task(conn, task)
                if video is None:
                    console.print(f"  #{task['id']} — skipped (no video row)")
                    continue
                console.print(f"  #{task['id']} — dry-run: would call LLM")
                console.print(
                    f"  Input: title={video.get('title', '?')!r} "
                    f"duration={video.get('duration_seconds')}s "
                    f"is_album_hint={_get_data(task).get('is_album', False)}"
                )
        return

    auto_ingested = 0
    awaiting_review = 0
    unmatched = 0

    yt_client = YouTubeClient(settings)
    await _fill_publication_dates(
        engine,
        yt_client,
        [task["related_video_id"] for task in task_rows if task["related_video_id"] is not None],
    )

    async with (
        TouhouDBClient.from_settings(settings) as tdb,
        ingestion_extractor(settings, tdb, yt_client) as extractor,
    ):
        for i, task_row in enumerate(task_rows, 1):
            tid = task_row["id"]
            data = _get_data(task_row)
            title = data.get("title", "?")
            short_title = title[:45] + "..." if len(title) > 48 else title

            with engine.connect() as conn:
                video_row = _video_for_task(conn, task_row)

            if video_row is None:
                console.print(
                    f"[{i}/{total}] #{tid}  {short_title!r}  — [red]skipped (no video row)[/red]"
                )
                continue

            result = None
            try:
                with engine.connect() as match_conn:
                    result = await extractor.find_match(
                        title=video_row.get("title") or "",
                        description=video_row.get("description") or "",
                        duration_seconds=video_row.get("duration_seconds"),
                        channel_name=video_row.get("channel_name"),
                        is_album_hint=data.get("is_album", False),
                        conn=match_conn,
                        youtube_video_id=video_row.get("video_id"),
                        published_at=video_row.get("published_at"),
                    )
            except Exception as exc:
                service = _identify_service(exc)
                if isinstance(exc, MetadataProviderError) and exc.http_status is not None:
                    console.print(f"[red]{escape(str(exc))}[/red]")
                    console.print(
                        "[yellow]Stopping enrichment after a provider rejection; "
                        "task failure counts were not changed.[/yellow]"
                    )
                    raise click.ClickException(str(exc)) from exc
                if verbose:
                    exc_name = f"{type(exc).__module__}.{type(exc).__name__}"
                    req = getattr(exc, "request", None)
                    url_hint = f" [{req.url}]" if req is not None else ""
                    console.print(
                        f"[{i}/{total}] #{tid}  {short_title!r}  "
                        f"— [red][{service}] {exc_name}{url_hint}: {exc!r}[/red]"
                    )
                    console.print(f"[dim]{traceback.format_exc()}[/dim]")
                else:
                    console.print(
                        f"[{i}/{total}] #{tid}  {short_title!r}  "
                        f"— [red][{service}] {type(exc).__name__}[/red]"
                    )
                # Track consecutive failures so the batch queue can skip tasks
                # that consistently time out (see manager.ENRICH_FAIL_LIMIT).
                fail_count = (_get_data(task_row).get("enrich_fail_count") or 0) + 1
                with engine.begin() as fc_conn:
                    manager.merge_task_data(fc_conn, tid, {"enrich_fail_count": fail_count})
                if fail_count >= manager.ENRICH_FAIL_LIMIT:
                    console.print(
                        f"  [dim]#{tid} has failed {fail_count} times — "
                        f"excluded from future batches. "
                        f"Use `lotad tasks resolve {tid}` to resolve manually.[/dim]"
                    )
                continue

            # Small inter-task delay to avoid hammering TouhouDB
            await asyncio.sleep(0.5)

            conf = result.confidence
            conf_color = _CONFIDENCE_COLOR.get(conf, "white")

            with engine.begin() as conn:
                manager.merge_task_data(conn, tid, _enrichment_data(result))

            # Auto-ingest HIGH confidence single_song matches only
            # (albums and composites require manual review to avoid bulk mistakes)
            if _can_auto_ingest(result):
                assert result.best_match is not None
                playlist_db_id = data.get("playlist_db_id")
                if playlist_db_id:
                    item = PlaylistItem(
                        video_id=video_row["video_id"],
                        title=video_row.get("title") or "",
                        description=video_row.get("description") or "",
                        channel_name=video_row.get("channel_name") or "",
                        duration_seconds=video_row.get("duration_seconds"),
                        published_at=video_row.get("published_at"),
                        position=0,
                        is_available=True,
                    )
                    tdb_id = result.best_match.touhoudb_id
                    ok = False
                    try:
                        async with IngestPipeline(settings) as pipeline:
                            ok = await pipeline.ingest_video(
                                item,
                                playlist_db_id=playlist_db_id,
                                bulk_match={item.video_id: tdb_id},
                            )
                    except Exception as exc:
                        console.print(f"  [red]Pipeline error: {exc}[/red]")

                    if ok:
                        with engine.begin() as conn:
                            yt_db_id = conn.execute(
                                sa.select(yt_table.c.id).where(yt_table.c.video_id == item.video_id)
                            ).scalar_one_or_none()
                            db_song_id = None
                            if yt_db_id:
                                db_song_id = conn.execute(
                                    sa.select(ps_table.c.song_id)
                                    .where(
                                        sa.and_(
                                            ps_table.c.youtube_video_id == yt_db_id,
                                            ps_table.c.removed_at.is_(None),
                                        )
                                    )
                                    .limit(1)
                                ).scalar_one_or_none()
                            manager.resolve_ingest_failed(conn, tid, song_id=db_song_id or tdb_id)
                        console.print(
                            f"[{i}/{total}] #{tid}  {short_title!r}  "
                            f"[{conf_color}]{conf}[/{conf_color}]  "
                            f"→ [green]ingested ✓[/green]  (TouhouDB #{tdb_id})"
                        )
                        auto_ingested += 1
                        continue
                    # Fall through to awaiting_review if pipeline failed

            if result.decision and result.decision.action != "match":
                console.print(
                    f"[{i}/{total}] #{tid} {short_title!r} → {result.decision.action}: "
                    + escape(result.decision.reason)
                )
                awaiting_review += 1
            elif result.best_match or result.track_results:
                console.print(
                    f"[{i}/{total}] #{tid}  {short_title!r}  "
                    f"[{conf_color}]{conf}[/{conf_color}]  → awaiting review"
                )
                awaiting_review += 1
            else:
                console.print(
                    f"[{i}/{total}] #{tid}  {short_title!r}  "
                    f"[{conf_color}]{conf}[/{conf_color}]  → no match"
                )
                unmatched += 1

    if not dry_run:
        console.print(
            f"\n[bold]Done.[/bold]  "
            f"[green]{auto_ingested} auto-ingested[/green]  "
            f"[yellow]{awaiting_review} awaiting review[/yellow]  "
            f"[red]{unmatched} unmatched[/red]"
        )
        if awaiting_review > 0:
            console.print("  Run [cyan]lotad tasks list --type INGEST_FAILED[/cyan] to review.")
