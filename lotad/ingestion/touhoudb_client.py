"""TouhouDB REST API client.

Usage::

    async with TouhouDBClient.from_settings(get_settings()) as client:
        detail = await client.get_song(12345)
        chain  = await client.resolve_original_chain(12345)

All public methods raise:
- ``CircuitBreakerOpen``  — breaker is open; don't retry
- ``httpx.HTTPStatusError`` — 4xx/5xx (non-retryable 4xx surfaced directly)
- ``httpx.NetworkError``    — network-level failure (after retries)
"""

from __future__ import annotations

import logging
import re
from typing import Any

import httpx
from pydantic import ValidationError
from tenacity import AsyncRetrying, retry_if_exception, stop_after_attempt, wait_exponential

from lotad.config import Settings
from lotad.ingestion.http_client import (
    CircuitBreaker,
    CircuitBreakerOpen,
    build_async_client,
    is_retryable,
)
from lotad.ingestion.touhoudb_ids import U2_AKIYAMA_ARTIST_ID, ZUN_ARTIST_ID
from lotad.ingestion.touhoudb_models import (
    AlbumDetail,
    AlbumDetailList,
    ArtistDetail,
    ImportedSongList,
    PartialImportedSongs,
    SongDetail,
    SongDetailList,
    SongNotes,
)

logger = logging.getLogger(__name__)

_YOUTUBE_ID_RE = re.compile(
    r"(?:youtu\.be/|youtube\.com/(?:watch\?v=|shorts/|embed/))([A-Za-z0-9_-]{11})"
)

# Fields requested from TouhouDB for full song detail (used during ingestion).
# Note: Notes is NOT a valid SongOptionalField and causes a 400 if requested.
# notes is returned in the base response without needing to be listed here.
_SONG_FIELDS = "Artists,Albums,Tags,PVs,AdditionalNames"
# Lighter field set used for search/scoring only — drops Tags and PVs which are
# not needed for candidate scoring and add significant payload for popular songs
# (a song like "Phantom Ensemble" has hundreds of arrangements, each with multiple
# PV entries). Reducing payload lowers TouhouDB serialisation time and reduces the
# chance of ReadTimeout on high-cardinality unfiltered searches.
_SEARCH_FIELDS = "Artists,Albums,AdditionalNames"
# Extended fields used when resolving original chains — adds WebLinks so we can
# detect multiple-original references in notes and unofficial link entries.
_CHAIN_FIELDS = "Artists,Albums,Tags,PVs,WebLinks,AdditionalNames"
# Fields requested for album detail (includes Tracks)
_ALBUM_FIELDS = "Artists,Tags,Tracks,AdditionalNames,Description,ReleaseEvent"
# Fields requested for artist detail — AdditionalNames only; Tags are not used
# during the enrich flow and add unnecessary payload to artist search responses.
# Valid ArtistOptionalField values: AdditionalNames, ArtistLinks, ArtistLinksReverse,
# BaseVoicebank, Description, MainPicture, Names, Tags, WebLinks
# ("Groups" is NOT a valid field — use ArtistLinks for group membership if needed)
_ARTIST_FIELDS = "AdditionalNames"

# Matches any touhoudb.com/S/<id> URL (http or https, with or without trailing slash)
_TOUHOUDB_SONG_RE = re.compile(r"touhoudb\.com/S/(\d+)", re.IGNORECASE)

# A later derivative can link back to this song, creating a false source cycle.
_DOWNSTREAM_LINK_PREFIX_RE = re.compile(
    r"\b(?:would go on to be used in|was later sampled in|was later arranged into)"
    r"[ \t]+(?:\[[^\]\r\n]*\]\()?(?:https?://)?(?:www\.)?\Z",
    re.IGNORECASE,
)

# テーマ・オブ・イースタンストーリー — many distinct ZUN-composed themes point to this
# as their originalVersionId, so the chain resolution treats their direct parent as a
# co-original rather than collapsing everything to this one leaf.
_EASTERN_STORY_TOUHOUDB_ID = 2445


def _is_official_theme_arrangement(detail: SongDetail) -> bool:
    arrangers = [credit for credit in detail.artists if "Arranger" in credit.role_list]
    if not arrangers:
        # TouhouDB uses Default producer credits on many ZUN/U2 game themes.
        arrangers = [
            credit
            for credit in detail.artists
            if credit.artist is not None
            and credit.artist.artistType == "Producer"
            and credit.role_list == ["Default"]
        ]
    return bool(arrangers) and all(
        credit.artist is not None and credit.artist.id in {ZUN_ARTIST_ID, U2_AKIYAMA_ARTIST_ID}
        for credit in arrangers
    )


def _extract_youtube_id(url: str) -> str | None:
    """Extract 11-char YouTube video ID from various URL formats."""
    m = _YOUTUBE_ID_RE.search(url)
    if m:
        return m.group(1)
    # Bare 11-char ID passed directly
    if re.fullmatch(r"[A-Za-z0-9_-]{11}", url):
        return url
    return None


def _extract_additional_original_ids(detail: SongDetail) -> set[int]:
    """
    Collect TouhouDB song references from notes and enabled web links.

    TouhouDB only supports one ``originalVersionId`` per song, so medleys that
    draw from multiple ZUN originals encode the extras in freeform notes or as
    unofficial web links.  This extracts all such IDs so the chain traversal can
    branch on them.

    Notes are NOT returned by the standard ``/api/songs/{id}`` endpoint — there
    is no valid "Notes" field in SongOptionalFields.  Callers must ensure
    ``detail.notes`` is populated via ``_fetch_song_notes`` before calling this.
    """
    ids: set[int] = set()

    if detail.notes:
        notes = detail.notes.all_text()
        for match in _TOUHOUDB_SONG_RE.finditer(notes):
            if not _DOWNSTREAM_LINK_PREFIX_RE.search(notes, 0, match.start()):
                ids.add(int(match.group(1)))

    # Unofficial references often use only the song title, with no "Original" label.
    for link in detail.webLinks:
        if not link.disabled:
            ids.update(int(m.group(1)) for m in _TOUHOUDB_SONG_RE.finditer(link.url))

    return ids


class OriginalChainError(ValueError):
    """An incomplete original chain cannot safely replace existing links."""


class TouhouDBClient:
    """
    Async client for the TouhouDB REST API.

    Wraps an httpx client with:
    - RFC-7234 disk-backed HTTP cache (via hishel)
    - Exponential-backoff retry on transient failures
    - Circuit breaker to avoid hammering an unavailable API
    """

    def __init__(
        self,
        settings: Settings,
        *,
        cache_dir: str = ".cache/http",
    ) -> None:
        self._settings = settings
        self._cache_dir = cache_dir
        self._circuit_breaker = CircuitBreaker(settings.touhoudb_circuit_breaker_threshold)
        self._http: Any = None  # hishel.AsyncCacheClient, set in __aenter__

    @classmethod
    def from_settings(cls, settings: Settings, **kwargs: Any) -> TouhouDBClient:
        return cls(settings, **kwargs)

    async def __aenter__(self) -> TouhouDBClient:
        self._http = build_async_client(
            base_url=self._settings.touhoudb_base_url,
            timeout=self._settings.touhoudb_request_timeout,
            cache_dir=self._cache_dir,
        )
        await self._http.__aenter__()
        return self

    async def __aexit__(self, *args: Any) -> None:
        if self._http is not None:
            await self._http.__aexit__(*args)
            self._http = None

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    async def _get(self, path: str, *, max_attempts: int | None = None, **params: Any) -> Any:
        """
        GET ``path`` with ``params``, respecting the circuit breaker and
        retrying on transient failures.

        Returns parsed JSON.  Raises on circuit-open or unrecoverable errors.
        """
        if self._circuit_breaker.is_open:
            raise CircuitBreakerOpen("TouhouDB circuit breaker is open; skipping network call")

        max_attempts = (
            max_attempts if max_attempts is not None else self._settings.touhoudb_max_retries
        )
        try:
            # AsyncRetrying handles intermediate retry waits + back-off.
            async for attempt in AsyncRetrying(
                stop=stop_after_attempt(max_attempts),
                wait=wait_exponential(multiplier=1, min=1, max=30),
                retry=retry_if_exception(is_retryable),
                reraise=True,
            ):
                with attempt:
                    attempt_num = attempt.retry_state.attempt_number
                    if attempt_num > 1:
                        logger.warning(
                            "TOUHOUDB: retry %d/%d for %s params=%r",
                            attempt_num,
                            max_attempts,
                            path,
                            params,
                        )
                    else:
                        logger.debug("TOUHOUDB: GET %s params=%r", path, params)
                    response = await self._http.get(path, params=params)
                    response.raise_for_status()
                    # Record success here — the ``else`` clause on try/except
                    # is dead code when ``return`` is inside the try block.
                    self._circuit_breaker.record_success()
                    return response.json()
        except Exception:
            self._circuit_breaker.record_failure()
            raise

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    async def lookup_by_youtube_url(self, url: str) -> SongDetail | None:
        """
        Look up a song by YouTube URL (or bare video ID).

        Uses the ``/songs/byPv`` endpoint which matches on PV entries
        stored in TouhouDB.  Returns ``None`` if no match is found (404).
        """
        video_id = _extract_youtube_id(url)
        if not video_id:
            logger.debug("Could not extract YouTube video ID from %r", url)
            return None

        try:
            data = await self._get(
                "/songs/byPv",
                pvService="Youtube",
                pvId=video_id,
                fields=_SONG_FIELDS,
                lang="Default",
            )
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code == 404:
                # 404 means "no match" — the API responded correctly, so
                # treat this as a success from the circuit-breaker's perspective.
                self._circuit_breaker.record_success()
                logger.debug("No TouhouDB match for YouTube video %s", video_id)
                return None
            raise
        if data is None:
            # TouhouDB returns HTTP 200 with a null body when no PV match is
            # found (rather than 404).  Treat this the same as 404.
            logger.debug("No TouhouDB match for YouTube video %s (null response)", video_id)
            return None
        return SongDetail.model_validate(data)

    async def get_song(self, song_id: int, *, fields: str = _SONG_FIELDS) -> SongDetail:
        """Fetch full song detail by TouhouDB song ID."""
        data = await self._get(f"/songs/{song_id}", fields=fields, lang="Default")
        return SongDetail.model_validate(data)

    async def _fetch_song_notes(self, song_id: int, *, strict: bool = False) -> SongNotes | None:
        """
        Fetch a song's notes via the ``/api/songs/{id}/for-edit`` endpoint.

        The standard ``/api/songs/{id}`` endpoint does not expose notes — there
        is no "Notes" entry in TouhouDB's ``SongOptionalFields`` enum.  The
        ``for-edit`` endpoint returns the full editable DTO including the bilingual
        notes object, which contains markdown links like
        ``[Song Title](http://touhoudb.com/S/123)`` that encode additional original
        references for medleys.

        Returns ``None`` if the endpoint returns a non-200 response or no notes
        field is present.
        """
        try:
            data = await self._get(f"/songs/{song_id}/for-edit")
        except httpx.HTTPStatusError:
            if strict:
                raise
            logger.debug("Could not fetch for-edit data for song %d", song_id)
            return None

        if strict and not isinstance(data, dict):
            raise OriginalChainError(f"Invalid notes response for song {song_id}")
        notes_data = data.get("notes") if isinstance(data, dict) else None
        if not notes_data:
            return None

        try:
            return SongNotes.model_validate(notes_data)
        except ValidationError:
            if strict:
                raise
            logger.debug("Could not parse notes for song %d", song_id)
            return None

    async def get_album(self, album_id: int) -> AlbumDetail:
        """Fetch full album detail by TouhouDB album ID."""
        data = await self._get(f"/albums/{album_id}", fields=_ALBUM_FIELDS, lang="Default")
        return AlbumDetail.model_validate(data)

    async def get_artist(self, artist_id: int) -> ArtistDetail:
        """Fetch full artist detail by TouhouDB artist ID."""
        data = await self._get(f"/artists/{artist_id}", fields=_ARTIST_FIELDS, lang="Default")
        return ArtistDetail.model_validate(data)

    async def resolve_original_chain(
        self,
        song_id: int,
        *,
        max_depth: int = 10,
        strict: bool = False,
    ) -> list[int]:
        """Resolve primary chains and source references at every non-leaf node."""
        completed: dict[int, list[int]] = {}
        heights: dict[int, int] = {}
        active: set[int] = set()

        async def visit(current_id: int, depth: int) -> list[int]:
            # Cached branches must still respect the depth of their new path.
            if current_id in active or depth + heights.get(current_id, 0) >= max_depth:
                message = f"Cycle or depth limit in original chain at song {current_id}"
                if strict:
                    raise OriginalChainError(message)
                logger.warning(message)
                return []
            if current_id in completed:
                return completed[current_id]
            try:
                detail = await self.get_song(current_id, fields=_CHAIN_FIELDS)
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code == 404:
                    if strict:
                        raise OriginalChainError(
                            f"Original song {current_id} returned 404"
                        ) from exc
                    logger.warning(f"Original song {current_id} returned 404")
                    return []
                raise
            active.add(current_id)
            try:
                if detail.originalVersionId is None:
                    result = [current_id]
                    heights[current_id] = 0
                else:
                    if detail.notes is None:
                        detail.notes = await self._fetch_song_notes(current_id, strict=strict)
                    sources = _extract_additional_original_ids(detail)
                    sources.discard(detail.originalVersionId)
                    result = await visit(detail.originalVersionId, depth + 1)
                    # Official themes derived from Eastern Story retain their own identity.
                    if (
                        detail.originalVersionId == _EASTERN_STORY_TOUHOUDB_ID
                        and _is_official_theme_arrangement(detail)
                    ):
                        result = [*result, current_id]
                    for source_id in sorted(sources):
                        result = [*result, *await visit(source_id, depth + 1)]
                    heights[current_id] = 1 + max(
                        heights.get(sid, 0) for sid in sources | {detail.originalVersionId}
                    )
                completed[current_id] = list(dict.fromkeys(result))
                return completed[current_id]
            finally:
                active.remove(current_id)

        return await visit(song_id, 0)

    async def bulk_match_playlist(
        self,
        playlist_id: str,
        *,
        max_results: int = 50,
    ) -> dict[str, int]:
        """
        Bulk-match all videos in a YouTube playlist against TouhouDB.

        Uses the ``/api/songLists/import`` endpoints (paginated) to retrieve
        TouhouDB match info for every video in the playlist in
        ``O(ceil(N / max_results))`` API calls instead of ``O(N)`` individual
        ``/songs/byPv`` calls.

        Returns a ``dict`` mapping YouTube video ID → TouhouDB song ID for
        every video that has a confirmed match.  Unmatched videos are omitted.

        The ``matchedSong`` returned by these endpoints is a basic
        ``SongForApiContract`` (no artists/tags/albums).  Callers should call
        ``get_song(id)`` for each matched ID to fetch full detail.

        Endpoint details (from VocaDB source, verified against TouhouDB)::

            # First page + playlist metadata
            GET /api/songLists/import?url=<yt-playlist-url>&parseAll=true
            → ImportedSongList  (top-level has .songs: PartialImportedSongs)

            # Subsequent pages
            GET /api/songLists/import-songs
                ?url=<yt-playlist-url>&pageToken=<token>&maxResults=<n>
            → PartialImportedSongs  (.nextPageToken is null on last page)

        Both endpoints are undocumented in Swagger (marked IgnoreApi=true in
        VocaDB source) but are stable UI-facing endpoints.

        Args:
            playlist_id: YouTube playlist ID (the ``PL…`` part, not a URL).
            max_results: items per page for subsequent pages (default 50).

        Raises:
            CircuitBreakerOpen: if the circuit breaker is open.
            httpx.HTTPStatusError: on unrecoverable API errors.
        """
        playlist_url = f"https://www.youtube.com/playlist?list={playlist_id}"
        matched: dict[str, int] = {}

        # --- First page (also returns playlist metadata) ---
        try:
            first_data = await self._get(
                "/songLists/import",
                url=playlist_url,
                parseAll="true",
            )
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code in (404, 501):
                logger.warning(
                    "songLists/import unavailable (status %d); falling back to per-video lookup",
                    exc.response.status_code,
                )
                return {}
            raise

        first = ImportedSongList.model_validate(first_data)
        for item in first.songs.items:
            if item.matchedSong is not None and item.pvId:
                matched[item.pvId] = item.matchedSong.id

        page_token: str | None = first.songs.nextPageToken

        # --- Subsequent pages ---
        while page_token:
            try:
                page_data = await self._get(
                    "/songLists/import-songs",
                    url=playlist_url,
                    pageToken=page_token,
                    maxResults=max_results,
                    parseAll="true",
                )
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code in (404, 501):
                    logger.warning(
                        "songLists/import-songs unavailable (status %d); stopping pagination",
                        exc.response.status_code,
                    )
                    break
                raise

            page = PartialImportedSongs.model_validate(page_data)
            for item in page.items:
                if item.matchedSong is not None and item.pvId:
                    matched[item.pvId] = item.matchedSong.id
            page_token = page.nextPageToken

        logger.info(
            "bulk_match_playlist %s: %d/%d videos matched",
            playlist_id,
            len(matched),
            first.songs.totalCount,
        )
        return matched

    async def get_songs_by_artist(
        self,
        artist_id: int,
        song_type: str = "Original",
        max_results: int = 50,
    ) -> list[SongDetail]:
        """
        Fetch all songs by an artist filtered by song type.

        Paginates automatically through the full result set using
        ``GET /api/songs`` with ``artistId`` and ``songTypes`` filters.

        Args:
            artist_id: TouhouDB artist ID (e.g. 1 for ZUN, 45 for U2 Akiyama).
            song_type: TouhouDB song type filter (default "Original").
            max_results: Page size for each API call (default 50).

        Returns:
            List of full ``SongDetail`` objects (with Artists, Albums, Tags).
        """
        all_songs: list[SongDetail] = []
        start = 0

        while True:
            data = await self._get(
                "/songs",
                **{"artistId[]": artist_id},
                childTags="false",
                artistParticipationStatus="Everything",
                songTypes=song_type,
                fields=_SONG_FIELDS,
                lang="Default",
                start=start,
                maxResults=max_results,
                getTotalCount="true",
            )
            page = SongDetailList.model_validate(data)
            all_songs.extend(page.items)

            fetched_so_far = start + len(page.items)
            if fetched_so_far >= page.totalCount or not page.items:
                break
            start = fetched_so_far

        logger.info(
            "get_songs_by_artist artist_id=%d type=%s: fetched %d songs",
            artist_id,
            song_type,
            len(all_songs),
        )
        return all_songs

    async def search_artists(
        self,
        query: str,
        *,
        max_results: int = 5,
        max_attempts: int | None = None,
    ) -> list[ArtistDetail]:
        """
        Text search for artists/circles by name.

        Uses ``GET /api/artists`` with ``nameMatchMode=Auto``, not exact-only matching.
        Returns enough detail to identify the TouhouDB artist ID for use
        as a filter in ``search_songs`` / ``search_albums``.
        """
        from lotad.ingestion.touhoudb_models import ArtistDetailList

        params: dict[str, Any] = {
            "query": query,
            "nameMatchMode": "Auto",
            "fields": _ARTIST_FIELDS,
            "lang": "Default",
            "maxResults": max_results,
            "getTotalCount": "false",
        }
        data = await self._get("/artists", max_attempts=max_attempts, **params)
        page = ArtistDetailList.model_validate(data)
        return page.items

    async def search_songs(
        self,
        query: str,
        *,
        artist_id: int | None = None,
        max_results: int = 10,
    ) -> list[SongDetail]:
        """
        Text search for songs by title.

        Uses ``GET /api/songs`` with ``nameMatchMode=Auto`` and
        ``preferAccurateMatches=true`` to prioritize exact titles on unfiltered
        searches. The server skips that preference when an artist filter is set.
        Returns ``SongDetail`` objects with artists, albums and aliases.

        Pass *artist_id* to filter by a specific TouhouDB artist (uses the
        ``artistId[]`` + ``artistParticipationStatus=Everything`` params).
        Note: ``artistName`` text filter is NOT supported by TouhouDB (returns 400).
        """
        # Auto alone can fill the bounded result page with broad matches; request
        # accurate matches explicitly. Avoid expensive popularity sorting (PR #40).
        params: dict[str, Any] = {
            "query": query,
            "nameMatchMode": "Auto",
            "preferAccurateMatches": "true",
            "fields": _SEARCH_FIELDS,
            "lang": "Default",
            "maxResults": max_results,
            "getTotalCount": "false",
        }
        if artist_id is not None:
            # The API binds the array name; a bare artistId is silently ignored.
            params["artistId[]"] = artist_id
            params["artistParticipationStatus"] = "Everything"

        data = await self._get("/songs", **params)
        page = SongDetailList.model_validate(data)
        return page.items

    async def search_albums(
        self,
        query: str,
        *,
        artist_id: int | None = None,
        max_results: int = 5,
    ) -> list[AlbumDetail]:
        """
        Text search for albums by title.

        Uses ``GET /api/albums`` with ``nameMatchMode=Words`` and
        ``preferAccurateMatches=true`` to prioritize prefix matches on unfiltered
        searches. The server skips that preference when an artist filter is set.
        Returns ``AlbumDetail`` objects including tracks for inspecting song IDs.

        Pass *artist_id* to filter by a specific TouhouDB artist using ``artistId[]``.
        Note: ``artistName`` text filter is NOT supported by TouhouDB (returns 400).
        """
        params: dict[str, Any] = {
            "query": query,
            # Preserve substring matching for short titles; Auto would use prefixes.
            "nameMatchMode": "Words",
            "preferAccurateMatches": "true",
            "fields": _ALBUM_FIELDS,
            "lang": "Default",
            "maxResults": max_results,
            "getTotalCount": "false",
        }
        if artist_id is not None:
            params["artistId[]"] = artist_id

        data = await self._get("/albums", **params)
        page = AlbumDetailList.model_validate(data)
        return page.items

    async def get_normalization_count(
        self,
        entity_type: str,
        entity_id: int,
    ) -> int:
        """
        Return the total arrangement count for an entity from TouhouDB.

        ``entity_type`` must be one of: ``"ORIGINAL_SONG"``, ``"ARTIST"``,
        ``"CIRCLE"``.

        Uses ``GET /api/songs`` with a filter and ``getTotalCount=true``,
        requesting zero items (only the count is needed).

        NOTE: Not called during ingestion.  This is infrastructure for M5's
        ``lotad/sync/normalization.py`` → ``NormalizationFetcher``, which
        populates the ``normalization_metrics`` table used by the scoring
        engine to weight scores by popularity.
        """
        params: dict[str, Any] = {
            "maxResults": 0,
            "getTotalCount": "true",
            "status": "Finished",
            "fields": "None",
        }

        if entity_type == "ORIGINAL_SONG":
            params["originalVersionId"] = entity_id
        elif entity_type in ("ARTIST", "CIRCLE"):
            params["artistId"] = entity_id
        else:
            raise ValueError(f"Unknown entity_type: {entity_type!r}")

        data = await self._get("/songs", **params)
        self._circuit_breaker.record_success()
        count = data.get("totalCount", 0) if isinstance(data, dict) else 0
        return int(count)
