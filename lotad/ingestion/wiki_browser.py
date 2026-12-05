"""Visible, user-assisted browser transport for the public Touhou Wiki API.

Requests stay inside one browser session. No cookies are exported to HTTPX;
its Response type is used only to share status/JSON handling with that client.
The isolated temporary profile is removed when the client closes.
"""

from __future__ import annotations

import json
import logging
from contextlib import AsyncExitStack
from tempfile import TemporaryDirectory
from typing import Any

import httpx
from playwright.async_api import Error, Page, async_playwright

logger = logging.getLogger(__name__)


class WikiBrowserError(RuntimeError):
    """A browser could not start or user-assisted clearance did not finish."""


class WikiBrowserTransport:
    def __init__(self, *, timeout: float = 30, challenge_timeout: float = 120) -> None:
        self.timeout = timeout
        self.challenge_timeout = challenge_timeout
        self._stack = AsyncExitStack()
        self._page: Page | None = None
        self._ready = False
        self._cache: dict[str, httpx.Response] = {}

    async def __aenter__(self) -> WikiBrowserTransport:
        try:
            playwright = await self._stack.enter_async_context(async_playwright())
            profile = self._stack.enter_context(TemporaryDirectory(prefix="lotad-wiki-browser-"))
            try:
                context = await playwright.chromium.launch_persistent_context(
                    profile, channel="chrome", headless=False
                )
            except Error:
                # Use installed Chrome when available; otherwise Playwright's Chromium.
                context = await playwright.chromium.launch_persistent_context(
                    profile, headless=False
                )
            self._stack.push_async_callback(context.close)
            self._page = context.pages[0] if context.pages else await context.new_page()
            logger.warning(
                "TOUHOUWIKI: visible browser opened. Complete any challenge in that window; "
                "LOTAD will resume automatically."
            )
            return self
        except BaseException as exc:
            await self._stack.aclose()
            if isinstance(exc, Error):
                raise WikiBrowserError(
                    "Could not open a visible browser. Install Chrome or run "
                    "'uv run playwright install chromium', then retry in a desktop session."
                ) from exc
            raise

    async def __aexit__(self, *args: Any) -> None:
        try:
            await self._stack.aclose()
        finally:
            self._page = None
            self._ready = False
            self._cache.clear()

    async def get(self, path: str, *, params: dict[str, Any]) -> httpx.Response:
        request = httpx.Request("GET", "https://en.touhouwiki.net" + path, params=params)
        url = str(request.url)
        if url in self._cache:
            return self._cache[url]
        if self._page is None:
            raise WikiBrowserError("Browser transport must be used as an async context manager")
        try:
            if not self._ready:
                response = await self._navigate(request)
            else:
                # Browser fetch uses the browser's network stack and session cookies.
                result = await self._page.evaluate(
                    """async ({url, timeout}) => {
                        const response = await fetch(url, {
                            credentials: 'same-origin',
                            signal: AbortSignal.timeout(timeout)
                        });
                        return {status: response.status,
                            headers: Object.fromEntries(response.headers.entries()),
                            body: await response.text()};
                    }""",
                    {"url": url, "timeout": self.timeout * 1000},
                )
                if result["headers"].get("cf-mitigated") == "challenge":
                    response = await self._navigate(request)
                else:
                    response = httpx.Response(
                        result["status"],
                        headers=_decoded_headers(result["headers"]),
                        text=result["body"],
                        request=request,
                    )
            # Cache only successful parse responses, in memory for this run.
            if response.is_success:
                try:
                    data = response.json()
                except ValueError as exc:
                    raise WikiBrowserError(
                        "Wiki browser returned HTML instead of API JSON"
                    ) from exc
                if isinstance(data, dict) and "parse" in data:
                    self._cache[url] = response
            return response
        except Error as exc:
            raise WikiBrowserError(
                "Wiki browser request failed or the window was closed. "
                "Keep the browser open while enrichment runs and retry."
            ) from exc

    async def _navigate(self, request: httpx.Request) -> httpx.Response:
        assert self._page is not None
        response = await self._page.goto(
            str(request.url), wait_until="domcontentloaded", timeout=self.timeout * 1000
        )
        if response is None:
            raise WikiBrowserError("Wiki browser navigation returned no response")
        headers = await response.all_headers()
        if headers.get("cf-mitigated") == "challenge":
            logger.warning(
                "TOUHOUWIKI: complete the challenge in the browser (waiting up to %s seconds).",
                self.challenge_timeout,
            )
            try:
                await self._page.wait_for_function(
                    """() => {
                        try {
                            const data = JSON.parse(document.body.innerText);
                            return data && (data.parse || data.error);
                        } catch { return false; }
                    }""",
                    timeout=self.challenge_timeout * 1000,
                )
            except Error as exc:
                raise WikiBrowserError(
                    "The browser challenge did not finish. Retry --browser and complete "
                    "the challenge, or increase --browser-challenge-timeout."
                ) from exc
            # A completed challenge navigated to the JSON response. Do not retain
            # the challenge document's status or HTML response headers.
            status = 200
            headers = {"content-type": "application/json"}
        else:
            status = response.status
        body = await self._page.locator("body").inner_text(timeout=self.timeout * 1000)
        if 200 <= status < 300:
            try:
                json.loads(body)
            except ValueError as exc:
                raise WikiBrowserError("Wiki browser returned HTML instead of API JSON") from exc
            self._ready = True
        return httpx.Response(status, headers=_decoded_headers(headers), text=body, request=request)


def _decoded_headers(headers: dict[str, str]) -> dict[str, str]:
    # Browser APIs have already decompressed/decoded the body. Forwarding these
    # headers would make HTTPX try to decompress it again or report a wrong length.
    return {
        key: value
        for key, value in headers.items()
        if key.lower() not in {"content-encoding", "content-length", "transfer-encoding"}
    }
