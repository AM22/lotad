"""Unit tests for TouhouDBWriter — respx-mocked, no network."""

from __future__ import annotations

import json

import httpx
import pytest
import respx

from lotad.contrib.touhoudb_session import AuthenticationError, TouhouDBSession
from lotad.contrib.touhoudb_writer import (
    PVAlreadyPresent,
    SongChanged,
    TouhouDBWriter,
    build_youtube_pv_edit,
)

BASE = "https://touhoudb.test/api"


def _session() -> TouhouDBSession:
    return TouhouDBSession(
        base_url=BASE,
        timeout=5.0,
        user_agent="lotad-test/0.0",
    )


def _empty_contract(song_id: int) -> dict[str, object]:
    """Minimal contract shape — only the fields we touch."""
    return {
        "id": song_id,
        "name": "Test Song",
        "status": "Approved",
        "pvs": [],
        "artists": [],
    }


@respx.mock
async def test_get_song_for_edit_returns_raw_dict():
    respx.get(f"{BASE}/songs/42/for-edit").mock(
        return_value=httpx.Response(200, json=_empty_contract(42))
    )
    async with _session() as s:
        contract = await TouhouDBWriter(s).get_song_for_edit(42)
    assert contract["id"] == 42
    assert contract["pvs"] == []


@respx.mock
async def test_add_youtube_pv_preserves_status_and_other_fields():
    respx.get(f"{BASE}/songs/42/for-edit").mock(
        return_value=httpx.Response(200, json=_empty_contract(42))
    )
    edit_route = respx.post(f"{BASE}/songs/42").mock(return_value=httpx.Response(200, text="42"))

    async with _session() as s:
        result = await TouhouDBWriter(s).add_youtube_pv(
            song_id=42,
            video_id="abcdefghijk",
            video_url="https://youtu.be/abcdefghijk",
            channel_name="Test Channel",
            video_title="My Test Upload",
            video_length_seconds=235,
            pv_type="Reprint",
            update_notes="Added via LOTAD test",
        )

    assert result == 42

    # Inspect what was actually posted.
    request = edit_route.calls.last.request
    assert request.headers["origin"] == "https://touhoudb.test"
    assert request.headers["content-type"].startswith("multipart/form-data")

    # Pull the 'contract' field out of the multipart body.
    body = request.content.decode("utf-8")
    payload_marker = "\r\n\r\n"
    # The multipart body has one part: name="contract"
    # Find the JSON between the marker and the trailing boundary.
    json_start = body.index(payload_marker) + len(payload_marker)
    json_end = body.rindex("\r\n--")
    contract = json.loads(body[json_start:json_end])

    assert contract["status"] == "Approved"
    assert contract["artists"] == []
    assert contract["name"] == "Test Song"
    assert contract["updateNotes"] == "Added via LOTAD test"
    assert len(contract["pvs"]) == 1
    pv = contract["pvs"][0]
    assert pv["service"] == "Youtube"
    assert pv["pvType"] == "Reprint"
    assert pv["pvId"] == "abcdefghijk"
    assert pv["url"] == "https://youtu.be/abcdefghijk"
    assert pv["author"] == "Test Channel"
    assert pv["name"] == "My Test Upload"
    assert pv["length"] == 235


@respx.mock
async def test_add_youtube_pv_raises_when_already_present():
    contract_with_pv = _empty_contract(42)
    contract_with_pv["pvs"] = [{"service": "Youtube", "pvId": "existing123", "pvType": "Original"}]
    respx.get(f"{BASE}/songs/42/for-edit").mock(
        return_value=httpx.Response(200, json=contract_with_pv)
    )
    edit_route = respx.post(f"{BASE}/songs/42")

    async with _session() as s:
        with pytest.raises(PVAlreadyPresent) as exc_info:
            await TouhouDBWriter(s).add_youtube_pv(
                song_id=42,
                video_id="abcdefghijk",
                video_url="https://youtu.be/abcdefghijk",
                channel_name=None,
                video_title=None,
                video_length_seconds=None,
                pv_type="Reprint",
                update_notes="should not submit",
            )

    assert exc_info.value.song_id == 42
    assert "existing123" in exc_info.value.existing_video_ids
    assert edit_route.call_count == 0


@respx.mock
async def test_add_youtube_pv_ignores_non_youtube_pvs_when_checking():
    """Songs with NicoNico or Bilibili PVs but no YouTube should still be eligible."""
    contract = _empty_contract(42)
    contract["pvs"] = [{"service": "NicoNicoDouga", "pvId": "sm12345", "pvType": "Original"}]
    respx.get(f"{BASE}/songs/42/for-edit").mock(return_value=httpx.Response(200, json=contract))
    respx.post(f"{BASE}/songs/42").mock(return_value=httpx.Response(200, text="42"))

    async with _session() as s:
        result = await TouhouDBWriter(s).add_youtube_pv(
            song_id=42,
            video_id="newvideo123",
            video_url="https://youtu.be/newvideo123",
            channel_name="ch",
            video_title="t",
            video_length_seconds=120,
            pv_type="Reprint",
            update_notes="ok",
        )
    assert result == 42


@respx.mock
async def test_submit_song_edit_propagates_http_error():
    respx.post(f"{BASE}/songs/42").mock(return_value=httpx.Response(403, text="forbidden"))

    async with _session() as s:
        with pytest.raises(httpx.HTTPStatusError):
            await TouhouDBWriter(s).submit_song_edit(
                {"id": 42, "name": "t", "pvs": [], "status": "Finished"},
                update_notes="fails",
            )


@respx.mock
async def test_submit_song_edit_rejects_change_after_review():
    contract = _empty_contract(42)
    respx.get(f"{BASE}/songs/42/for-edit").mock(
        return_value=httpx.Response(200, json={**contract, "name": "Changed by another editor"})
    )
    async with _session() as session:
        with pytest.raises(SongChanged):
            await TouhouDBWriter(session).submit_song_edit(
                contract,
                update_notes="Add PV",
                expected_contract=contract,
            )
    assert all(call.request.method == "GET" for call in respx.calls)


def test_build_youtube_pv_edit_changes_only_pvs_and_keeps_input():
    contract = {**_empty_contract(42), "futureField": {"preserve": [1, 2]}}
    updated = build_youtube_pv_edit(
        contract,
        video_id="abcdefghijk",
        video_url="https://youtu.be/abcdefghijk",
        channel_name="Uploader",
        video_title="Video",
        video_length_seconds=123,
        pv_type="Reprint",
    )
    assert contract["pvs"] == []
    assert {key: value for key, value in updated.items() if key != "pvs"} == {
        key: value for key, value in contract.items() if key != "pvs"
    }


@respx.mock
async def test_writer_reports_login_redirect_as_expired_session():
    respx.get(f"{BASE}/songs/42/for-edit").mock(
        return_value=httpx.Response(302, headers={"location": "/User/Login?ReturnUrl=x"})
    )
    async with _session() as session:
        with pytest.raises(AuthenticationError):
            await TouhouDBWriter(session).get_song_for_edit(42)
