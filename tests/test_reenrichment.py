"""Queue selection and CLI scope for deliberate re-enrichment; no production services."""

import importlib
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock

import pytest
import sqlalchemy as sa
from click.testing import CliRunner

from lotad.tasks import manager

cli = importlib.import_module("lotad.cli.tasks.enrich")


@pytest.fixture
def queue(monkeypatch):
    table = sa.Table(
        "tasks",
        sa.MetaData(),
        sa.Column("id", sa.Integer, primary_key=True),
        sa.Column("task_type", sa.String),
        sa.Column("status", sa.String),
        sa.Column("llm_enriched_at", sa.DateTime),
        sa.Column("created_at", sa.DateTime),
        sa.Column("data", sa.JSON),
    )
    engine = sa.create_engine("sqlite://")
    table.create(engine)
    now = datetime.now(UTC)
    rows = [
        {
            "id": i,
            "task_type": "INGEST_FAILED",
            "status": "OPEN",
            "llm_enriched_at": None,
            "created_at": now + timedelta(seconds=i),
            "data": {},
        }
        for i in range(1, 7)
    ]
    rows[1]["llm_enriched_at"] = now
    rows[2]["data"] = {"enrich_fail_count": manager.ENRICH_FAIL_LIMIT}
    rows[3]["status"] = "RESOLVED"
    rows[4]["status"] = "DISMISSED"
    rows[5]["task_type"] = "REVIEW_CHARACTER_MAPPING"
    with engine.begin() as conn:
        conn.execute(table.insert(), rows)
    monkeypatch.setattr(manager, "tasks", table)
    with engine.begin() as conn:
        yield conn, table, now
    engine.dispose()


def test_reenrichment_selects_only_open_ingest_tasks_and_includes_prior_failures(queue):
    conn, _, _ = queue
    assert [r["id"] for r in manager.list_ingest_failed_for_enrichment(conn)] == [1]
    assert [
        r["id"] for r in manager.list_ingest_failed_for_enrichment(conn, reenrich=True, limit=None)
    ] == [1, 3, 2]
    assert [
        r["id"] for r in manager.list_ingest_failed_for_enrichment(conn, reenrich=True, limit=2)
    ] == [1, 3]


def test_successful_reruns_move_behind_older_enrichments(queue):
    conn, table, now = queue
    conn.execute(
        table.update().where(table.c.id.in_([1, 3])).values(llm_enriched_at=now + timedelta(days=1))
    )
    assert [
        r["id"] for r in manager.list_ingest_failed_for_enrichment(conn, reenrich=True, limit=1)
    ] == [2]


@pytest.mark.parametrize(
    "args,limit,reenrich",
    [
        (["--all"], 50, False),
        (["--reenrich"], 50, True),
        (["--all", "--reenrich", "--limit", "0", "--dry-run"], None, True),
        (["--reenrich", "--limit", "10"], 10, True),
        (["--id", "123"], 50, False),
    ],
)
def test_cli_has_explicit_unbounded_scope(monkeypatch, args, limit, reenrich):
    run = AsyncMock()
    monkeypatch.setattr(cli, "_run_enrich", run)
    result = CliRunner().invoke(cli.tasks_enrich, args)
    assert result.exit_code == 0, result.output
    assert run.await_args.kwargs["limit"] == limit
    assert run.await_args.kwargs["reenrich"] == reenrich


@pytest.mark.parametrize("args", [["--limit", "-1"], ["--id", "0"], ["--all", "--id", "1"]])
def test_invalid_scope_never_runs(monkeypatch, args):
    run = AsyncMock()
    monkeypatch.setattr(cli, "_run_enrich", run)
    assert CliRunner().invoke(cli.tasks_enrich, args).exit_code == 2
    run.assert_not_called()


async def test_dry_run_reads_rows_without_constructing_api_clients(monkeypatch):
    engine = MagicMock()
    conn = engine.connect.return_value.__enter__.return_value
    conn.execute.return_value.mappings.return_value.one_or_none.return_value = {
        "title": "PV",
        "duration_seconds": 123,
    }
    select = MagicMock(return_value=[{"id": 1, "related_video_id": 2, "data": {}}])
    monkeypatch.setattr(cli.manager, "list_ingest_failed_for_enrichment", select)
    monkeypatch.setattr(cli, "get_settings", MagicMock())
    monkeypatch.setattr(cli, "get_engine", lambda: engine)
    no_api = MagicMock(side_effect=AssertionError("Must not initialize an API client"))
    monkeypatch.setattr(cli, "YouTubeClient", no_api)
    monkeypatch.setattr(cli, "ingestion_extractor", no_api)
    monkeypatch.setattr(cli.TouhouDBClient, "from_settings", no_api)
    await cli._run_enrich(task_id=None, enrich_all=True, reenrich=True, dry_run=True, limit=None)
    select.assert_called_once_with(conn, limit=None, reenrich=True)
    no_api.assert_not_called()
    engine.begin.assert_not_called()


async def test_id_does_not_reenrich_resolved_tasks(monkeypatch):
    engine = MagicMock()
    monkeypatch.setattr(cli, "get_settings", MagicMock())
    monkeypatch.setattr(cli, "get_engine", lambda: engine)
    monkeypatch.setattr(
        cli.manager, "get_task", lambda *args: {"task_type": "INGEST_FAILED", "status": "RESOLVED"}
    )
    no_api = MagicMock(side_effect=AssertionError("No API call"))
    monkeypatch.setattr(cli, "YouTubeClient", no_api)
    await cli._run_enrich(task_id=1, enrich_all=False, reenrich=True, dry_run=False, limit=50)
    no_api.assert_not_called()
    engine.begin.assert_not_called()


async def test_backfill_only_selected_missing_dates_preserves_existing_metadata():
    from types import SimpleNamespace

    from lotad.db.models import youtube_videos

    engine = sa.create_engine("sqlite://")
    youtube_videos.create(engine)
    known = datetime(2020, 1, 1, tzinfo=UTC)
    published = datetime(2019, 12, 11, tzinfo=UTC)
    with engine.begin() as conn:
        conn.execute(
            youtube_videos.insert(),
            [
                {
                    "id": i,
                    "video_id": f"v{i}",
                    "title": "Stored title",
                    "published_at": known if i == 2 else None,
                }
                for i in range(1, 5)
            ],
        )
    lookup = MagicMock(return_value={"v1": published})
    youtube = SimpleNamespace(get_video_publication_dates=lookup)
    await cli._fill_publication_dates(engine, youtube, [1, 2, 3])
    lookup.assert_called_once_with(["v1", "v3"])
    with engine.connect() as conn:
        rows = (
            conn.execute(sa.select(youtube_videos).order_by(youtube_videos.c.id)).mappings().all()
        )
    assert rows[0]["published_at"] == published.replace(tzinfo=None)
    assert rows[1]["published_at"] == known.replace(tzinfo=None)
    assert rows[2]["published_at"] is None  # unavailable video stays unknown
    assert rows[3]["published_at"] is None  # unselected video is not backfilled
    assert all(row["title"] == "Stored title" for row in rows)
    lookup.reset_mock()
    await cli._fill_publication_dates(engine, youtube, [1, 2])
    lookup.assert_not_called()
    engine.dispose()
