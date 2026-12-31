"""Exercise task identity and the missing-original retry wizard without external I/O."""

from __future__ import annotations

import asyncio
from copy import deepcopy
from io import StringIO
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import click
import pytest
import sqlalchemy as sa
from click.testing import CliRunner
from rich.console import Console

from lotad.agents.shared_extraction import VideoType
from lotad.cli.tasks import _actions, _wizards
from lotad.db.models import SourceType, TaskType, playlist_songs, tasks
from lotad.ingestion import pipeline as ingestion_pipeline
from lotad.ingestion.pipeline import IngestPipeline, VideoIngestResult
from lotad.ingestion.youtube_client import PlaylistItem
from tests.test_playlist_sync import sync_db as sync_db


@pytest.mark.parametrize("user_input", ["q\n", "Q\n", " q \n", "\n"])
@pytest.mark.parametrize("fail_count", [0, _wizards.manager.ENRICH_FAIL_LIMIT])
def test_unenriched_ingest_wizard_quits_without_changing_task(monkeypatch, user_input, fail_count):
    ctx = {
        "task": {"data": {"title": "Album crossfade", "enrich_fail_count": fail_count}},
        "video": {"title": "Album crossfade", "duration_seconds": 301},
    }
    original = deepcopy(ctx)
    engine = MagicMock(side_effect=AssertionError("Quitting must not access the database"))
    monkeypatch.setattr(_wizards, "get_engine", engine)

    @click.command()
    def wizard():
        asyncio.run(_wizards._resolve_ingest_failed(16848, ctx))

    result = CliRunner().invoke(wizard, input=user_input)

    assert result.exit_code == 0, result.output
    assert "Quit." in result.output
    assert result.output.count("Choice") == 1
    assert ctx == original
    engine.assert_not_called()


def test_ingestion_dropped_tasks_preserve_independent_playlist_context(sync_db):
    pipeline = object.__new__(IngestPipeline)
    with sync_db.begin() as conn:
        pipeline._create_task(
            TaskType.DROPPED_VIDEO,
            "First playlist",
            {"playlist_db_id": 1, "position": 4},
            conn,
            related_video_id=1,
        )
        pipeline._create_task(
            TaskType.DROPPED_VIDEO,
            "Second playlist",
            {"source_playlist_db_id": 2, "playlist_song_ids": [10], "position": 8},
            conn,
            related_video_id=1,
        )
        pipeline._create_task(
            TaskType.DROPPED_VIDEO,
            "Second playlist updated",
            {"source_playlist_db_id": 2, "position": 9},
            conn,
            related_video_id=1,
        )
        rows = conn.execute(sa.select(tasks).order_by(tasks.c.id)).mappings().all()
    assert len(rows) == 2
    assert rows[0]["title"] == "First playlist"
    assert rows[0]["data"]["position"] == 4
    assert rows[1]["title"] == "Second playlist updated"
    assert rows[1]["data"]["position"] == 9
    assert rows[1]["data"]["playlist_song_ids"] == [10]


def test_ingestion_legacy_dropped_task_updates_in_same_playlist(sync_db):
    pipeline = object.__new__(IngestPipeline)
    with sync_db.begin() as conn:
        conn.execute(
            tasks.insert().values(
                task_type=TaskType.DROPPED_VIDEO,
                title="Legacy",
                data={"playlist_db_id": 1},
                related_video_id=1,
            )
        )
        pipeline._create_task(
            TaskType.DROPPED_VIDEO,
            "Current",
            {"source_playlist_db_id": 1, "playlist_db_id": 1},
            conn,
            related_video_id=1,
        )
        row = conn.execute(sa.select(tasks)).mappings().one()
    assert row["title"] == "Current"


def test_fill_missing_info_retry_uses_open_transaction(sync_db, monkeypatch):
    retry = MagicMock()
    monkeypatch.setattr(_wizards, "get_engine", lambda: sync_db)
    monkeypatch.setattr(_wizards, "_resolve_original_song_chain_tasks", retry)
    monkeypatch.setattr(_wizards.click, "prompt", lambda *args, **kwargs: "R")

    def check_connection(conn):
        assert conn.in_transaction()
        return 0

    retry.side_effect = check_connection
    _wizards._resolve_fill_missing_info(
        1,
        {"task": {"data": {"original_touhoudb_ids": [200]}}},
    )
    retry.assert_called_once()


@pytest.mark.parametrize("matched", [False, True])
@pytest.mark.parametrize("standalone_exists", [False, True])
async def test_ingest_result_distinguishes_skipped_assignment(
    sync_db, monkeypatch, matched, standalone_exists
):
    if standalone_exists:
        with sync_db.begin() as conn:
            conn.execute(playlist_songs.update().values(source_type=SourceType.INDIVIDUAL_VIDEO))
    pipeline = object.__new__(IngestPipeline)
    pipeline._engine = sync_db
    pipeline._tdb = SimpleNamespace(
        lookup_by_youtube_url=AsyncMock(return_value={} if matched else None)
    )
    monkeypatch.setattr(pipeline, "_upsert_youtube_video", lambda item, conn: 2)
    monkeypatch.setattr(ingestion_pipeline, "apply_touhoudb_detail", AsyncMock(return_value=1))
    kwargs = {"playlist_db_id": 2, "video_type_hint": VideoType.COMPOSITE_TRACKS}
    item = PlaylistItem(video_id="new", title="Composite", position=0)

    result = await pipeline.ingest_video_result(item, **kwargs)
    assert result.matched is matched
    assert result.playlist_association_skipped is (matched and standalone_exists)
    # Sync and single-song callers retain the boolean contract, including skips.
    assert await pipeline.ingest_video(item, **kwargs) is matched


@pytest.mark.parametrize(
    ("results", "expected_ingested", "expected_skipped"),
    [
        ([VideoIngestResult(True), VideoIngestResult(True, True), VideoIngestResult(True)], 2, 1),
        ([VideoIngestResult(True, True)] * 3, 0, 3),
        ([VideoIngestResult(True)] * 3, 3, 0),
        ([VideoIngestResult(False)] * 3, 0, 0),
    ],
)
async def test_composite_output_reports_skips_and_keeps_timestamps(
    monkeypatch, results, expected_ingested, expected_skipped
):
    output = StringIO()
    monkeypatch.setattr(_actions, "console", Console(file=output, width=140, color_system=None))
    engine = MagicMock()
    duration_conn = engine.connect.return_value.__enter__.return_value
    duration_conn.execute.return_value.scalar_one_or_none.side_effect = [180, 240, 100]
    monkeypatch.setattr(_actions, "get_engine", lambda: engine)
    monkeypatch.setattr(_actions, "get_settings", lambda: object())
    factory = MagicMock()
    ingest = AsyncMock(side_effect=results)
    factory.return_value.__aenter__.return_value.ingest_video_result = ingest
    monkeypatch.setattr(_actions, "IngestPipeline", factory)
    resolve = MagicMock()
    monkeypatch.setattr(_actions.manager, "resolve_ingest_failed", resolve)

    await _actions._do_ingest_composite(
        123,
        {"playlist_db_id": 2},
        {"video_id": "composite"},
        [12345, 12346, 12347],
        video_type=VideoType.COMPOSITE_TRACKS,
    )

    text = output.getvalue()
    assert text.count("skipped: standalone playlist association already exists") == expected_skipped
    if expected_ingested + expected_skipped:
        assert f"Ingested {expected_ingested}/3 tracks." in text
        assert "Task #123 resolved." in text
        resolve.assert_called_once_with(
            engine.begin.return_value.__enter__.return_value, 123, song_id=0
        )
        assert [call.kwargs["youtube_timestamp_seconds"] for call in ingest.await_args_list] == [
            0,
            180,
            420,
        ]
    else:
        assert "Task remains open." in text
        resolve.assert_not_called()
        duration_conn.execute.assert_not_called()
    if expected_skipped:
        label = "assignment" if expected_skipped == 1 else "assignments"
        assert f"Skipped {expected_skipped} existing standalone {label}." in text
    if expected_skipped == 1:
        assert "✓ TouhouDB #12345 @ 0:00" in text
        assert "! TouhouDB #12346 skipped: standalone playlist association already exists" in text
        assert "✓ TouhouDB #12347 @ 7:00" in text
