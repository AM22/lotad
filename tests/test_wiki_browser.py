from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from click.testing import CliRunner
from playwright.async_api import Error

from lotad.cli import originals as cli
from lotad.ingestion.wiki_browser import WikiBrowserError, WikiBrowserTransport


@pytest.fixture
def transport():
    transport = WikiBrowserTransport(timeout=5, challenge_timeout=10)
    page = MagicMock()
    response = MagicMock(status=200)
    response.all_headers = AsyncMock(return_value={"content-type": "application/json"})
    page.goto = AsyncMock(return_value=response)
    page.locator.return_value.inner_text = AsyncMock(return_value='{"parse":{"title":"Music"}}')
    page.wait_for_function = AsyncMock()
    page.evaluate = AsyncMock(
        return_value={
            "status": 200,
            "headers": {"content-type": "application/json"},
            "body": '{"parse":{"title":"Stage 1"}}',
        }
    )
    transport._page = page
    return transport


async def test_first_request_navigates_then_fetches_in_browser_and_caches(transport):
    music = {"page": "A Game/Music", "format": "json"}
    response = await transport.get("/api.php", params=music)
    assert response.json()["parse"]["title"] == "Music"
    assert response.request.url.params["page"] == "A Game/Music"
    transport._page.evaluate.assert_not_called()
    assert await transport.get("/api.php", params=music) is response
    transport._page.goto.assert_awaited_once()
    result = await transport.get("/api.php", params={"page": "A Game/Spell Cards/Stage 1"})
    assert result.json()["parse"]["title"] == "Stage 1"
    script, args = transport._page.evaluate.call_args.args
    assert "credentials: 'same-origin'" in script
    assert args["timeout"] == 5000


@pytest.mark.parametrize("initial", [True, False])
async def test_challenge_waits_for_user_then_returns_json(transport, initial):
    transport._ready = not initial
    transport._page.evaluate.return_value = {
        "status": 403,
        "headers": {"cf-mitigated": "challenge"},
        "body": "Challenge HTML",
    }
    navigation = transport._page.goto.return_value
    navigation.status = 403
    navigation.all_headers.return_value = {"cf-mitigated": "challenge"}
    result = await transport.get("/api.php", params={"page": "Game/Music"})
    assert result.status_code == 200
    assert result.json()["parse"]["title"] == "Music"
    assert "cf-mitigated" not in result.headers
    assert transport._page.wait_for_function.call_args.kwargs["timeout"] == 10000


async def test_challenge_timeout_is_actionable_and_not_cached(transport):
    transport._page.goto.return_value.all_headers.return_value = {"cf-mitigated": "challenge"}
    transport._page.wait_for_function.side_effect = Error("Timeout")
    with pytest.raises(WikiBrowserError, match="browser-challenge-timeout"):
        await transport.get("/api.php", params={"page": "Game/Music"})
    assert not transport._cache


@pytest.mark.parametrize("status", [403, 429, 500])
async def test_ordinary_http_errors_remain_errors(transport, status):
    transport._page.goto.return_value.status = status
    transport._page.locator.return_value.inner_text.return_value = "Error HTML"
    response = await transport.get("/api.php", params={"page": "Game/Music"})
    with pytest.raises(httpx.HTTPStatusError):
        response.raise_for_status()
    transport._page.wait_for_function.assert_not_called()
    assert not transport._cache


@pytest.mark.parametrize("ready", [False, True])
async def test_unexpected_html_is_not_cached(transport, ready):
    transport._ready = ready
    transport._page.locator.return_value.inner_text.return_value = "HTML"
    transport._page.evaluate.return_value["body"] = "HTML"
    with pytest.raises(WikiBrowserError, match="instead of API JSON"):
        await transport.get("/api.php", params={"page": "Game/Music"})
    assert not transport._cache


async def test_missing_page_json_reaches_shared_api_handler_without_cache(transport):
    transport._page.locator.return_value.inner_text.return_value = (
        '{"error":{"code":"missingtitle"}}'
    )
    result = await transport.get("/api.php", params={"page": "Game/Missing"})
    assert result.json()["error"]["code"] == "missingtitle"
    assert not transport._cache


async def test_closed_browser_has_actionable_error(transport):
    transport._page.goto.side_effect = Error("Target closed")
    with pytest.raises(WikiBrowserError, match="window was closed"):
        await transport.get("/api.php", params={"page": "Game/Music"})


@pytest.mark.parametrize("fail_launch", [False, True])
async def test_browser_lifecycle_cleans_temporary_profile(monkeypatch, fail_launch):
    from pathlib import Path

    from lotad.ingestion import wiki_browser as module

    playwright = MagicMock()
    manager = MagicMock()
    manager.__aenter__ = AsyncMock(return_value=playwright)
    manager.__aexit__ = AsyncMock()
    monkeypatch.setattr(module, "async_playwright", lambda: manager)
    context = MagicMock()
    context.pages = [MagicMock()]
    context.close = AsyncMock()
    launch = AsyncMock(return_value=context)
    if fail_launch:
        launch.side_effect = Error("Browser missing")
    playwright.chromium.launch_persistent_context = launch
    transport = WikiBrowserTransport()
    if fail_launch:
        with pytest.raises(WikiBrowserError, match="install chromium"):
            await transport.__aenter__()
        assert launch.await_count == 2
    else:
        with pytest.raises(RuntimeError, match="parser failure"):
            async with transport:
                assert Path(launch.call_args.args[0]).is_dir()
                raise RuntimeError("parser failure")
        context.close.assert_awaited_once()
    assert not Path(launch.call_args.args[0]).exists()
    manager.__aexit__.assert_awaited_once()


async def test_wiki_client_uses_browser_transport(monkeypatch):
    from lotad.config import Settings
    from lotad.ingestion import wiki_browser as module
    from lotad.ingestion.touhouwiki_client import TouhouWikiClient

    browser = MagicMock()
    browser.__aenter__ = AsyncMock()
    browser.__aexit__ = AsyncMock()
    browser.get = AsyncMock(
        return_value=httpx.Response(
            200,
            json={"parse": {"wikitext": "{{MusicRoom|category=Title theme|title=Name}}"}},
            request=httpx.Request("GET", "https://en.touhouwiki.net/api.php"),
        )
    )
    factory = MagicMock(return_value=browser)
    monkeypatch.setattr(module, "WikiBrowserTransport", factory)
    settings = Settings(database_url="sqlite://", anthropic_api_key="test", youtube_api_key="test")
    async with TouhouWikiClient(
        settings, transport="browser", browser_challenge_timeout=42
    ) as client:
        assert len(await client.get_song_listing("Game")) == 1
    assert factory.call_args.kwargs["challenge_timeout"] == 42
    browser.__aexit__.assert_awaited_once()


def test_cli_passes_browser_options_and_reports_errors(monkeypatch):
    run = AsyncMock(side_effect=WikiBrowserError("Complete the challenge"))
    monkeypatch.setattr(cli, "_run_enrich", run)
    result = CliRunner().invoke(
        cli.originals,
        [
            "enrich",
            "--game",
            "EoSD",
            "--dry-run",
            "--browser",
            "--browser-challenge-timeout",
            "60",
        ],
    )
    assert result.exit_code == 1
    assert "Error: Complete the challenge" in result.output
    assert run.call_args.kwargs["browser"] is True
    assert run.call_args.kwargs["browser_challenge_timeout"] == 60
    assert run.call_args.kwargs["dry_run"] is True


@pytest.mark.parametrize("ready", [False, True])
async def test_browser_decoded_response_does_not_get_decompressed_again(transport, ready):
    transport._ready = ready
    headers = {
        "content-type": "application/json",
        "content-encoding": "gzip",
        "content-length": "10",
    }
    transport._page.goto.return_value.all_headers.return_value = headers
    transport._page.evaluate.return_value["headers"] = headers
    response = await transport.get("/api.php", params={"page": "Game/Music"})
    assert response.json()["parse"]
    assert "content-encoding" not in response.headers
    assert response.headers["content-length"] != "10"
