"""Opt-in, read-only checks against the deployed TouhouDB service."""

from __future__ import annotations

import os
import re
from pathlib import Path
from urllib.parse import urljoin

import pytest

from lotad.contrib.touhoudb_session import AuthenticationError, TouhouDBSession
from lotad.contrib.touhoudb_writer import PVAlreadyPresent, TouhouDBWriter, build_youtube_pv_edit

pytestmark = pytest.mark.skipif(
    os.environ.get("LOTAD_LIVE_TOUHOUDB") != "1" or os.environ.get("CI") == "true",
    reason="Set LOTAD_LIVE_TOUHOUDB=1 outside CI for real, read-only service checks",
)


def _session() -> TouhouDBSession:
    return TouhouDBSession(
        base_url="https://touhoudb.com/api",
        timeout=30,
        user_agent="LOTAD-contrib/0.1 (+https://github.com/AM22/lotad)",
    )


async def test_live_anonymous_session_requires_login():
    async with _session() as session:
        with pytest.raises(AuthenticationError):
            await session.verify()


async def test_live_client_exposes_login_and_multipart_song_edit():
    async with _session() as session:
        page = await session.http.get("https://touhoudb.com/User/Login")
        page.raise_for_status()
        script = re.search(r'<script[^>]+src="(/assets/index-[^"]+\.js)"', page.text)
        assert script is not None, "Deployed bundle changed; inspect the live login client"
        response = await session.http.get(urljoin(str(page.url), script[1]))
        response.raise_for_status()
        assert "/api/users/login" in response.text
        assert "keepLoggedIn" in response.text
        assert "/api/songs/" in response.text
        assert 'append("contract",JSON.stringify(' in response.text
        assert "/api/antiforgery/token" not in response.text
        assert "requestVerificationToken" not in response.text


async def test_live_saved_session_can_read_editable_song():
    session_path = Path(os.environ.get("TOUHOUDB_SESSION_PATH", ".cache/touhoudb_session.json"))
    if not session_path.is_file():
        pytest.skip("Run lotad contrib login first; credentials are never read from tests")
    async with _session() as session:
        session.load(session_path)
        assert await session.verify()
        # Select a public song rather than requiring access to the user's database.
        response = await session.request("GET", "/songs", params={"maxResults": 1})
        song_id = response.json()["items"][0]["id"]
        contract = await TouhouDBWriter(session).get_song_for_edit(song_id)
        assert contract["id"] == song_id
        assert isinstance(contract["pvs"], list)
        assert contract["status"] in {"Draft", "Finished", "Approved", "Locked"}


async def test_live_public_editable_contract_and_pv_preparation():
    async with _session() as session:
        response = await session.request("GET", "/songs", params={"maxResults": 1})
        song_id = response.json()["items"][0]["id"]
        writer = TouhouDBWriter(session)
        original = await writer.get_song_for_edit(song_id)
        assert original == await writer.get_song_for_edit(song_id)
        arguments = dict(
            video_id="LOTADTEST01",
            video_url="https://youtu.be/LOTADTEST01",
            channel_name="Read-only contract test",
            video_title="Never submitted",
            video_length_seconds=0,
            pv_type="Reprint",
        )
        if any(pv["service"].lower() == "youtube" for pv in original["pvs"]):
            with pytest.raises(PVAlreadyPresent):
                build_youtube_pv_edit(original, **arguments)
        else:
            updated = build_youtube_pv_edit(original, **arguments)
            assert updated["status"] == original["status"]
            assert len(updated["pvs"]) == len(original["pvs"]) + 1
            assert {key: value for key, value in updated.items() if key != "pvs"} == {
                key: value for key, value in original.items() if key != "pvs"
            }
