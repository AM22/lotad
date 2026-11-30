"""Async client for the en.touhouwiki.net MediaWiki API.

Used by ``lotad originals enrich`` to backfill ``stage`` / ``is_boss`` /
character mappings on ``original_songs``.  Mirrors the patterns in
``touhoudb_client.py``: hishel-cached httpx, tenacity retries, circuit breaker.

Two endpoints are exposed:

* :meth:`get_song_listing` — parses ``<game>/Music`` into themed
  categories with their template bodies, ready for category-and-title
  parsing in :mod:`lotad.ingestion.touhouwiki_parser`.
* :meth:`get_spell_card_owners` — fetches a stage's indexed spell-card pages and
  returns the unique set of card owners (used to assign candidate characters
  to non-boss stage themes).

The HTTP transport uses an RFC-aware disk cache at ``.cache/http/wiki``.
The optional visible browser transport caches successful responses only for
the current run and uses an isolated temporary browser profile.
"""

from __future__ import annotations

import logging
from typing import Any, Literal

from tenacity import AsyncRetrying, retry_if_exception, stop_after_attempt, wait_exponential

from lotad.config import Settings
from lotad.ingestion.http_client import (
    CircuitBreaker,
    CircuitBreakerOpen,
    build_async_client,
    is_retryable,
)
from lotad.ingestion.touhouwiki_parser import (
    parse_music_rooms,
    parse_spell_card_owners,
    spell_card_pages,
)

logger = logging.getLogger(__name__)

_WIKI_API_BASE = "https://en.touhouwiki.net"
_API_PATH = "/api.php"


class TouhouWikiClient:
    """Thin async wrapper around the MediaWiki ``action=parse`` endpoint."""

    def __init__(
        self,
        settings: Settings,
        *,
        cache_dir: str = ".cache/http/wiki",
        transport: Literal["http", "browser"] = "http",
        browser_challenge_timeout: float = 120,
    ) -> None:
        self._transport = transport
        self._browser_challenge_timeout = browser_challenge_timeout
        self._settings = settings
        self._cache_dir = cache_dir
        self._circuit_breaker = CircuitBreaker(settings.touhoudb_circuit_breaker_threshold)
        self._stage_pages: dict[str, dict[tuple[int, bool], list[str]]] = {}
        self._http: Any = None  # hishel.AsyncCacheClient, set in __aenter__

    @classmethod
    def from_settings(cls, settings: Settings, **kwargs: Any) -> TouhouWikiClient:
        return cls(settings, **kwargs)

    async def __aenter__(self) -> TouhouWikiClient:
        if self._transport == "browser":
            from lotad.ingestion.wiki_browser import WikiBrowserTransport

            self._http = WikiBrowserTransport(
                timeout=self._settings.touhoudb_request_timeout,
                challenge_timeout=self._browser_challenge_timeout,
            )
        else:
            self._http = build_async_client(
                base_url=_WIKI_API_BASE,
                timeout=self._settings.touhoudb_request_timeout,
                cache_dir=self._cache_dir,
                http2=True,
            )
        await self._http.__aenter__()
        return self

    async def __aexit__(self, *args: Any) -> None:
        if self._http is not None:
            await self._http.__aexit__(*args)
            self._http = None

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    async def _get(self, **params: Any) -> Any:
        if self._circuit_breaker.is_open:
            raise CircuitBreakerOpen("Touhou Wiki circuit breaker is open; skipping network call")

        max_attempts = self._settings.touhoudb_max_retries
        try:
            async for attempt in AsyncRetrying(
                stop=stop_after_attempt(max_attempts),
                wait=wait_exponential(multiplier=1, min=1, max=30),
                retry=retry_if_exception(is_retryable),
                reraise=True,
            ):
                with attempt:
                    n = attempt.retry_state.attempt_number
                    if n > 1:
                        logger.warning(
                            "TOUHOUWIKI: retry %d/%d for params=%r", n, max_attempts, params
                        )
                    else:
                        logger.debug("TOUHOUWIKI: GET params=%r", params)
                    response = await self._http.get(_API_PATH, params=params)
                    response.raise_for_status()
                    self._circuit_breaker.record_success()
                    return response.json()
        except Exception:
            self._circuit_breaker.record_failure()
            raise

    async def _fetch_wikitext(self, page_title: str) -> str | None:
        """Fetch the raw wikitext for a page, or None if it doesn't exist."""
        data = await self._get(
            action="parse",
            page=page_title,
            prop="wikitext",
            format="json",
            formatversion="2",
            redirects="1",
        )
        if isinstance(data, dict) and "error" in data:
            code = data["error"].get("code", "")
            # missingtitle / nosuchsection: legitimate "page not found"
            if code in {"missingtitle", "nosuchpage", "nosuchsection"}:
                logger.info("TOUHOUWIKI: page %r not found", page_title)
                return None
            raise ValueError(f"Touhou Wiki API error for {page_title!r}: {data['error']}")

        parse = data.get("parse") if isinstance(data, dict) else None
        if not parse:
            raise ValueError(f"Missing parse response for {page_title!r}")
        wikitext = parse.get("wikitext")
        if isinstance(wikitext, dict):
            # formatversion=1 wraps the text in {"*": "..."}; defend for both.
            wikitext = wikitext.get("*")
        if not isinstance(wikitext, str):
            raise ValueError(f"Missing wikitext for {page_title!r}")
        return wikitext

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    async def get_song_listing(self, game_slug: str) -> dict[str, str] | None:
        """Fetch MusicRoom entries from the game's Music page."""
        wikitext = await self._fetch_wikitext(f"{game_slug}/Music")
        return parse_music_rooms(wikitext) if wikitext is not None else None

    async def get_spell_card_owners(
        self, game_slug: str, stage: int, *, is_phantasm: bool = False
    ) -> list[str] | None:
        """Combine indexed routes; None means the stage sources are incomplete."""
        if is_phantasm and stage != 7:
            raise ValueError("Phantasm must use database stage 7")
        if game_slug not in self._stage_pages:
            index = await self._fetch_wikitext(f"{game_slug}/Spell Cards")
            self._stage_pages[game_slug] = (
                spell_card_pages(index, game_slug) if index is not None else {}
            )
        pages = self._stage_pages[game_slug].get((stage, is_phantasm), [])
        if not pages:
            return None
        owners: list[str] = []
        for page in pages:
            wikitext = await self._fetch_wikitext(page)
            if wikitext is None:
                return None
            owners.extend(parse_spell_card_owners(wikitext))
        return list(dict.fromkeys(owners))
