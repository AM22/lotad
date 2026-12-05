"""Failure-path tests; live API contracts are checked in test_contrib_live.py."""

from __future__ import annotations

import json
import stat

import httpx
import pytest
import respx

from lotad.config import TouhouDBSettings
from lotad.contrib.touhoudb_session import AuthenticationError, SessionNotLoaded, TouhouDBSession

BASE = "https://touhoudb.test/api"


def _session() -> TouhouDBSession:
    return TouhouDBSession(base_url=BASE, timeout=5.0, user_agent="lotad-test/0.0")


@respx.mock
async def test_login_accepts_no_content_and_verifies_cookie():
    respx.post(f"{BASE}/users/login").mock(
        return_value=httpx.Response(
            204,
            headers={"set-cookie": ".AspNetCore.Cookies=test-cookie; Path=/; Secure"},
        )
    )
    identity = respx.get(f"{BASE}/users/current").mock(
        return_value=httpx.Response(200, json={"name": "test_user"})
    )
    async with _session() as session:
        await session.login("test_user", "test-password")
        assert session.username == "test_user"
    assert ".AspNetCore.Cookies=test-cookie" in identity.calls.last.request.headers["cookie"]
    assert len(respx.calls) == 2


@respx.mock
async def test_login_rejects_failure_without_echoing_response():
    respx.post(f"{BASE}/users/login").mock(return_value=httpx.Response(400, text="sensitive"))
    async with _session() as session:
        with pytest.raises(AuthenticationError, match="HTTP 400") as exc:
            await session.login("test_user", "test-password")
    assert "sensitive" not in str(exc.value)


@pytest.mark.parametrize(
    "status,location",
    [
        (401, ""),
        (302, "/User/Login?ReturnUrl=x"),
        (302, "https://touhoudb.test/User/Login?ReturnUrl=x"),
    ],
)
@respx.mock
async def test_verify_normalizes_expired_authentication(status, location):
    respx.get(f"{BASE}/users/current").mock(
        return_value=httpx.Response(status, headers={"location": location})
    )
    async with _session() as session:
        with pytest.raises(AuthenticationError, match="expired"):
            await session.verify()
    assert len(respx.calls) == 1


@respx.mock
async def test_verify_does_not_hide_other_redirects():
    respx.get(f"{BASE}/users/current").mock(
        return_value=httpx.Response(302, headers={"location": "/Error?code=404"})
    )
    async with _session() as session:
        with pytest.raises(httpx.HTTPStatusError):
            await session.verify()


@respx.mock
async def test_save_load_preserves_cookie_without_token(tmp_path):
    respx.post(f"{BASE}/users/login").mock(
        return_value=httpx.Response(
            204,
            headers={"set-cookie": ".AspNetCore.Cookies=test-cookie; Path=/; Secure"},
        )
    )
    identity = respx.get(f"{BASE}/users/current").mock(
        return_value=httpx.Response(200, json={"name": "test_user"})
    )
    path = tmp_path / "session.json"
    async with _session() as session:
        await session.login("test_user", "test-password")
        session.save(path)
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    assert "test-password" not in path.read_text()
    assert "xsrf_token" not in json.loads(path.read_text())
    async with _session() as restored:
        restored.load(path)
        assert restored.username is None
        assert await restored.verify() == "test_user"
    assert ".AspNetCore.Cookies=test-cookie" in identity.calls.last.request.headers["cookie"]
    assert identity.calls.last.request.headers["origin"] == "https://touhoudb.test"


@pytest.mark.parametrize("contents", ["{", "[]", '{"cookies": []}', '{"cookies": [{}]}'])
async def test_load_rejects_invalid_session(tmp_path, contents):
    path = tmp_path / "session.json"
    path.write_text(contents)
    async with _session() as session:
        with pytest.raises(SessionNotLoaded):
            session.load(path)


def test_load_missing_file_raises(tmp_path):
    with pytest.raises(SessionNotLoaded):
        _session().load(tmp_path / "missing.json")


def test_authentication_settings_do_not_require_unrelated_credentials(tmp_path, monkeypatch):
    for name in ("DATABASE_URL", "ANTHROPIC_API_KEY", "YOUTUBE_API_KEY"):
        monkeypatch.delenv(name, raising=False)
    settings = TouhouDBSettings(_env_file=tmp_path / "missing.env")
    assert settings.touhoudb_base_url == "https://touhoudb.com/api"
