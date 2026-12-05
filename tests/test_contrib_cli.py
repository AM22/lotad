"""Exercise operator decisions and batch failures without publishing real edits."""

from __future__ import annotations

import json
from types import SimpleNamespace

import httpx
import pytest
import respx
import sqlalchemy as sa
from click.testing import CliRunner

from lotad.cli.contrib import add_videos
from lotad.db import models

BASE = "https://touhoudb.test/api"


@pytest.fixture
def cli_setup(monkeypatch):
    engine = sa.create_engine("sqlite://")
    models.metadata.create_all(
        engine,
        tables=[
            models.songs,
            models.youtube_videos,
            models.playlists,
            models.playlist_songs,
        ],
    )
    with engine.begin() as conn:
        conn.execute(
            models.playlists.insert().values(
                id=1, name="Test", youtube_playlist_id="PL", display_order=1
            )
        )
        for song_id in (1, 2, 3):
            conn.execute(
                models.songs.insert().values(
                    id=song_id, touhoudb_id=song_id, title=f"Song {song_id}"
                )
            )
            conn.execute(
                models.youtube_videos.insert().values(
                    id=song_id,
                    video_id=f"v{song_id:010d}",
                    channel_name="Fan uploads",
                    is_available=True,
                )
            )
            conn.execute(
                models.playlist_songs.insert().values(
                    song_id=song_id,
                    playlist_id=1,
                    youtube_video_id=song_id,
                    source_type="INDIVIDUAL_VIDEO",
                )
            )
    settings = SimpleNamespace(
        touhoudb_base_url=BASE,
        touhoudb_request_timeout=5,
        touhoudb_edit_user_agent="test",
        touhoudb_session_path="unused",
    )
    monkeypatch.setattr(add_videos, "get_settings", lambda: settings)
    monkeypatch.setattr(add_videos, "get_engine", lambda: engine)
    monkeypatch.setattr(add_videos.TouhouDBSession, "load", lambda *args: None)
    with respx.mock as router:
        router.get(f"{BASE}/users/current").respond(200, json={"name": "test_user"})
        for song_id in (1, 2, 3):
            router.get(f"{BASE}/songs/{song_id}/for-edit").respond(200, json=_contract(song_id))
        yield router
    engine.dispose()


def _contract(song_id):
    return {
        "id": song_id,
        "status": "Approved",
        "names": [{"value": f"Song {song_id}"}],
        "pvs": [],
        "untouched": [1, 2],
    }


@pytest.mark.parametrize("args", [[], ["--dry-run"]])
def test_preview_checks_live_contract_without_post(cli_setup, args):
    result = CliRunner().invoke(add_videos.add_videos_cmd, args)
    assert result.exit_code == 0, result.output
    assert "previewed=3 submitted=0" in result.output
    assert all(call.request.method == "GET" for call in cli_setup.calls)
    assert all(call.request.url.path != "/api/users/current" for call in cli_setup.calls)


def test_apply_requires_confirmation_and_preserves_entry(cli_setup):
    route = cli_setup.post(f"{BASE}/songs/1").respond(200, text="1")
    result = CliRunner().invoke(
        add_videos.add_videos_cmd, ["--apply", "--limit", "1"], input="\ny\n"
    )
    assert result.exit_code == 0, result.output
    body = route.calls.last.request.content.decode()
    payload = json.loads(body[body.index("\r\n\r\n") + 4 : body.rindex("\r\n--")])
    assert payload["status"] == "Approved"
    assert payload["untouched"] == [1, 2]
    assert payload["pvs"][0]["pvType"] == "Reprint"
    assert payload["updateNotes"] == add_videos._UPDATE_NOTES
    assert cli_setup.get(f"{BASE}/songs/1/for-edit").call_count == 2


def test_declined_edit_is_not_posted(cli_setup):
    result = CliRunner().invoke(
        add_videos.add_videos_cmd, ["--apply", "--limit", "1"], input="\nn\n"
    )
    assert result.exit_code == 0, result.output
    assert "skipped=1" in result.output
    assert all(call.request.method == "GET" for call in cli_setup.calls)


def test_original_type_requires_operator_choice(cli_setup):
    route = cli_setup.post(f"{BASE}/songs/1").respond(200, text="1")
    result = CliRunner().invoke(
        add_videos.add_videos_cmd, ["--apply", "--limit", "1"], input="Original\ny\n"
    )
    assert result.exit_code == 0, result.output
    assert "verified artist upload" in result.output
    body = route.calls.last.request.content.decode()
    payload = json.loads(body[body.index("\r\n\r\n") + 4 : body.rindex("\r\n--")])
    assert payload["pvs"][0]["pvType"] == "Original"


def test_interrupted_review_returns_failure_without_post(cli_setup):
    result = CliRunner().invoke(add_videos.add_videos_cmd, ["--apply"], input="")
    assert result.exit_code == 1, result.output
    assert "failed=1 unattempted=2" in result.output
    assert all(call.request.method == "GET" for call in cli_setup.calls)


def test_existing_pv_is_skipped_before_confirmation(cli_setup):
    cli_setup.get(f"{BASE}/songs/1/for-edit").respond(
        200,
        json={
            **_contract(1),
            "pvs": [{"service": "Youtube", "pvId": "existing123"}],
        },
    )
    result = CliRunner().invoke(add_videos.add_videos_cmd, ["--apply", "--limit", "1"])
    assert result.exit_code == 0, result.output
    assert "PV type" not in result.output
    assert "skipped=1" in result.output


@pytest.mark.parametrize(
    "status,location", [(401, ""), (302, "/User/Login?ReturnUrl=x"), (429, "")]
)
def test_auth_expiry_and_rate_limit_stop_batch_with_failure(cli_setup, status, location):
    cli_setup.post(f"{BASE}/songs/1").respond(status, headers={"location": location})
    result = CliRunner().invoke(add_videos.add_videos_cmd, ["--apply"], input="\ny\n")
    assert result.exit_code == 1, result.output
    assert "failed=1 unattempted=2" in result.output


def test_mixed_results_return_nonzero(cli_setup):
    cli_setup.post(f"{BASE}/songs/1").respond(200, text="1")
    cli_setup.post(f"{BASE}/songs/2").respond(500)
    cli_setup.get(f"{BASE}/songs/3/for-edit").respond(
        200,
        json={
            **_contract(3),
            "pvs": [{"service": "Youtube", "pvId": "existing123"}],
        },
    )
    result = CliRunner().invoke(add_videos.add_videos_cmd, ["--apply"], input="\ny\n\ny\n")
    assert result.exit_code == 1, result.output
    assert "submitted=1 skipped=1 failed=1 unattempted=0" in result.output


def test_timeout_stops_batch_without_retrying_write(cli_setup):
    route = cli_setup.post(f"{BASE}/songs/1").mock(side_effect=httpx.ReadTimeout("timeout"))
    result = CliRunner().invoke(add_videos.add_videos_cmd, ["--apply"], input="\ny\n")
    assert result.exit_code == 1, result.output
    assert "failed=1 unattempted=2" in result.output
    assert route.call_count == 1


def test_changed_contract_is_not_published(cli_setup):
    cli_setup.get(f"{BASE}/songs/1/for-edit").mock(
        side_effect=[
            httpx.Response(200, json=_contract(1)),
            httpx.Response(200, json={**_contract(1), "status": "Finished"}),
        ]
    )
    result = CliRunner().invoke(
        add_videos.add_videos_cmd, ["--apply", "--limit", "1"], input="\ny\n"
    )
    assert result.exit_code == 1, result.output
    assert "changed after preview" in result.output
    assert all(call.request.method == "GET" for call in cli_setup.calls)


@pytest.mark.parametrize("args", [["--limit", "-1"], ["--limit", "0"], ["--apply", "--dry-run"]])
def test_invalid_options_rejected_before_io(args):
    result = CliRunner().invoke(add_videos.add_videos_cmd, args)
    assert result.exit_code == 2
