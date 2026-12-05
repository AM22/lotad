"""Cookie authentication and Origin headers for TouhouDB's deployed API.

The deployed web client logs in with JSON and uses the resulting cookie for
edits. It does not fetch an antiforgery token. See docs/touhoudb-contrib.md
for the observed service behavior and read-only verification commands.
"""

from __future__ import annotations

import json
import logging
import os
import time
from http.cookiejar import Cookie
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any
from urllib.parse import urlparse

import httpx

from lotad.config import Settings

logger = logging.getLogger(__name__)


class AuthenticationError(Exception):
    """Login failed or the persisted session has expired."""


class SessionNotLoaded(Exception):
    """Operation requires a logged-in session but none was loaded."""


class TouhouDBSession:
    """Cookie session for authenticated TouhouDB calls.

    Lifecycle::

        async with TouhouDBSession.from_settings(settings) as session:
            await session.login(username, password)
            await session.verify()              # confirms cookie is valid
            session.save(settings.touhoudb_session_path)

        # Later, in another process:
        async with TouhouDBSession.from_settings(settings) as session:
            session.load(settings.touhoudb_session_path)
            await session.verify()
            # …pass `session` to TouhouDBWriter…
    """

    _LOGIN_PATH = "/users/login"
    _CURRENT_USER_PATH = "/users/current"

    def __init__(
        self,
        *,
        base_url: str,
        timeout: float,
        user_agent: str,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._origin = self._derive_origin(base_url)
        self._timeout = timeout
        self._user_agent = user_agent
        self._http: httpx.AsyncClient | None = None
        self._username: str | None = None

    @classmethod
    def from_settings(cls, settings: Settings) -> TouhouDBSession:
        return cls(
            base_url=settings.touhoudb_base_url,
            timeout=settings.touhoudb_request_timeout,
            user_agent=settings.touhoudb_edit_user_agent,
        )

    @staticmethod
    def _derive_origin(base_url: str) -> str:
        # base_url is e.g. "https://touhoudb.com/api"; the Origin header must be
        # the bare scheme+host ("https://touhoudb.com"). The OriginHeaderCheck
        # attribute on edit endpoints rejects requests without a matching origin.
        parsed = urlparse(base_url)
        if not parsed.scheme or not parsed.netloc:
            raise ValueError(f"Invalid base_url for session: {base_url!r}")
        return f"{parsed.scheme}://{parsed.netloc}"

    async def __aenter__(self) -> TouhouDBSession:
        self._http = httpx.AsyncClient(
            base_url=self._base_url,
            timeout=self._timeout,
            follow_redirects=False,
            headers={
                "User-Agent": self._user_agent,
                "Accept": "application/json",
                "Origin": self._origin,
            },
        )
        return self

    async def __aexit__(self, *args: Any) -> None:
        if self._http is not None:
            await self._http.aclose()
            self._http = None

    @property
    def http(self) -> httpx.AsyncClient:
        if self._http is None:
            raise SessionNotLoaded("Session must be used as an async context manager")
        return self._http

    @property
    def username(self) -> str | None:
        return self._username

    async def request(self, method: str, path: str, **kwargs: Any) -> httpx.Response:
        """Reject expired authentication before interpreting an API response."""
        response = await self.http.request(method, path, **kwargs)
        location = urlparse(response.headers.get("location", "")).path.rstrip("/").lower()
        if response.status_code == 401 or (response.is_redirect and location == "/user/login"):
            self._username = None
            raise AuthenticationError("Session expired; run 'lotad contrib login' again.")
        response.raise_for_status()
        return response

    async def login(self, username: str, password: str, *, keep_logged_in: bool = True) -> None:
        """POST /api/users/login. Cookie jar gains the auth cookie on success."""
        body = {
            "userName": username,
            "password": password,
            "keepLoggedIn": keep_logged_in,
        }
        self._username = None
        self.http.cookies.clear()
        response = await self.http.post(self._LOGIN_PATH, json=body)
        if response.status_code not in (200, 204):
            raise AuthenticationError(f"Login failed for {username!r}: HTTP {response.status_code}")
        await self.verify()

    async def verify(self) -> str:
        """Return the authenticated identity from the real API."""
        response = await self.request("GET", self._CURRENT_USER_PATH)
        try:
            data = response.json()
        except ValueError as exc:
            raise AuthenticationError("Identity endpoint did not return JSON") from exc
        name = data.get("name") if isinstance(data, dict) else None
        if not isinstance(name, str) or not name.strip():
            raise AuthenticationError("Identity endpoint did not return a username")
        self._username = name
        return name

    # ------------------------------------------------------------------
    # Persistence
    # ------------------------------------------------------------------

    def save(self, path: str | Path) -> None:
        """Atomically save session cookies with owner-only file permissions."""
        if not self._username or not self.http.cookies:
            raise SessionNotLoaded("Log in and verify the session before saving it")
        cookies: list[dict[str, Any]] = []
        for cookie in self.http.cookies.jar:
            cookies.append(
                {
                    "name": cookie.name,
                    "value": cookie.value,
                    "domain": cookie.domain,
                    "path": cookie.path,
                    "expires": cookie.expires,
                    "secure": cookie.secure,
                }
            )
        payload = {
            "cookies": cookies,
            "username": self._username,
            "saved_at": int(time.time()),
        }
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        with NamedTemporaryFile("w", dir=path.parent, encoding="utf-8", delete=False) as handle:
            temporary = Path(handle.name)
            try:
                json.dump(payload, handle, indent=2)
                handle.close()
                os.replace(temporary, path)
            finally:
                temporary.unlink(missing_ok=True)
        logger.debug("Wrote TouhouDB session to %s", path)

    def load(self, path: str | Path) -> None:
        """Restore cookie jar + antiforgery token from a file written by ``save()``."""
        path = Path(path)
        if not path.exists():
            raise SessionNotLoaded(f"No saved session at {path}. Run `lotad contrib login` first.")
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
            cookies = [_make_cookie(entry) for entry in payload["cookies"]]
            if not cookies:
                raise ValueError("Empty cookie jar")
        except (OSError, ValueError, KeyError, TypeError) as exc:
            raise SessionNotLoaded(f"Cannot load session at {path}; log in again") from exc
        self.http.cookies.clear()
        for cookie in cookies:
            self.http.cookies.jar.set_cookie(cookie)
        self._username = None  # Identity is established only by a fresh verify().


def _make_cookie(entry: dict[str, Any]) -> Cookie:
    """Reconstruct a stdlib Cookie from a save() dict."""
    return Cookie(
        version=0,
        name=entry["name"],
        value=entry["value"],
        port=None,
        port_specified=False,
        domain=entry["domain"],
        domain_specified=bool(entry["domain"]),
        domain_initial_dot=entry["domain"].startswith("."),
        path=entry["path"],
        path_specified=bool(entry["path"]),
        secure=bool(entry.get("secure", False)),
        expires=entry.get("expires"),
        discard=False,
        comment=None,
        comment_url=None,
        rest={},
        rfc2109=False,
    )
