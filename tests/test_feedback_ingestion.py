"""Production feedback regressions with mocked HTTP, catalog and database boundaries."""

from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import click
import httpx
import pytest
from click.testing import CliRunner

from lotad.agents.claude_extractor import ClaudeExtractor
from lotad.agents.ingestion_backend import ingestion_extractor
from lotad.agents.openai_extractor import (
    OPENAI_URL,
    MetadataProviderError,
    OpenAIExtractor,
    catalog_candidate,
)
from lotad.agents.openai_feedback_repairs import FeedbackDecision
from lotad.agents.shared_contracts import Decision, Extraction
from lotad.agents.shared_extraction import VideoClassification, VideoType
from lotad.benchmark.models import Matrix
from lotad.benchmark.providers import build_request
from lotad.cli.tasks import _wizards
from lotad.cli.tasks.enrich import _can_auto_ingest, _enrichment_data, _run_enrich
from lotad.cli.tasks.show import _render_ingest_failed_section
from lotad.config import Settings
from lotad.ingestion.touhoudb_models import AlbumDetail, SongDetail


@pytest.fixture
def settings():
    return Settings(
        _env_file=None,
        database_url="sqlite://",
        youtube_api_key="test",
        openai_api_key="test-openai-key",
        anthropic_api_key="",
        ingestion_llm_backend="openai_feedback",
    )


@pytest.fixture
def tdb():
    return SimpleNamespace(
        search_artists=AsyncMock(return_value=[]),
        search_songs=AsyncMock(return_value=[]),
        search_albums=AsyncMock(return_value=[]),
        get_album=AsyncMock(),
        get_song=AsyncMock(side_effect=lambda song_id: SongDetail(id=song_id, name="Track")),
    )


def extraction(**changes):
    values = {
        "video_type": "single_song",
        "confidence_in_classification": "HIGH",
        "song_title": "蛍狩り",
        "arranger_names": ["Escarmew"],
        "original_song_names": ["Source theme"],
    }
    values.update(changes)
    return Extraction(**values)


def completion(value, **changes):
    result = {
        "id": "resp-test",
        "model": "gpt-6-luna",
        "status": "completed",
        "output": [
            {
                "type": "message",
                "content": [{"type": "output_text", "text": value.model_dump_json()}],
            }
        ],
        "usage": {
            "input_tokens": 100,
            "output_tokens": 40,
            "input_tokens_details": {"cached_tokens": 20, "cache_write_tokens": 30},
            "output_tokens_details": {"reasoning_tokens": 0},
        },
    }
    result.update(changes)
    return result


def responses(respx_mock, extracted, decision):
    return respx_mock.post(OPENAI_URL).mock(
        side_effect=[
            httpx.Response(200, json=completion(extracted)),
            httpx.Response(200, json=completion(decision)),
        ]
    )


@pytest.mark.parametrize("kind", ["single_song", "composite_tracks", "unknown"])
async def test_album_retrieval_does_not_require_album_classification(settings, tdb, kind):
    from lotad.agents.shared_contracts import Video

    tdb.search_albums.return_value = [AlbumDetail(id=1, name="An EP")]
    tdb.get_album.return_value = AlbumDetail(id=2, name="Linked release")
    candidate, _, searches = await OpenAIExtractor(settings, tdb)._candidates(
        extraction(video_type=kind, album_title="An EP", tracks=[{"title": "A track"}]),
        None,
        Video(video_id="", title="Upload", description="https://touhoudb.com/Al/2"),
    )
    assert {c.id for c in candidate if c.entity_type == "album"} == {1, 2}
    tdb.get_album.assert_awaited_once_with(2)
    tdb.search_albums.assert_awaited_once_with("An EP", artist_id=None, max_results=5)
    assert any(s.get("linked_id") == 2 for s in searches)


@pytest.mark.parametrize("status", [404, 503])
async def test_album_link_failure_is_not_silently_an_empty_pool(settings, tdb, status):
    from lotad.agents.shared_contracts import Video

    response = httpx.Response(
        status, request=httpx.Request("GET", "https://touhoudb.com/api/albums/2")
    )
    tdb.get_album.side_effect = httpx.HTTPStatusError(
        "failed", request=response.request, response=response
    )
    call = OpenAIExtractor(settings, tdb)._candidates(
        extraction(), None, Video(video_id="", title="https://touhoudb.com/Al/2")
    )
    if status == 503:
        with pytest.raises(httpx.HTTPStatusError):
            await call
    else:
        _, _, searches = await call
        assert searches[0]["status"] == "not_found"


async def find(extractor):
    return await extractor.find_match(
        title="Translated upload title",
        description="Title: 蛍狩り\nArranger: Escarmew",
        duration_seconds=301,
        channel_name="Uploader",
        youtube_video_id="abcdefghijk",
    )


def comment_request(**changes):
    value = {
        "type": "function_call",
        "call_id": "comments-1",
        "name": "request_more_context",
        "arguments": json.dumps({"reason": "Source theme is missing"}),
    }
    value.update(changes)
    return completion(extraction(), output=[value])


async def test_requested_comments_reach_extraction_and_feedback(settings, tdb, respx_mock):
    youtube = SimpleNamespace(get_video_comments=MagicMock(return_value=["Source is KAGE"]))
    route = respx_mock.post(OPENAI_URL).mock(
        side_effect=[
            httpx.Response(200, json=comment_request()),
            httpx.Response(200, json=completion(extraction(original_song_names=["KAGE"]))),
            httpx.Response(200, json=completion(Decision(action="stub", reason="Source supplied"))),
        ]
    )
    result = await find(OpenAIExtractor(settings, tdb, youtube_client=youtube))
    youtube.get_video_comments.assert_called_once_with("abcdefghijk", max_results=15)
    first, second, feedback = [json.loads(c.request.content) for c in route.calls]
    assert first["tools"][0]["name"] == "request_more_context"
    assert first["tool_choice"] == "auto" and first["parallel_tool_calls"] is False
    assert second["tool_choice"] == "none"
    assert second["input"][-2]["call_id"] == second["input"][-1]["call_id"] == "comments-1"
    assert json.loads(second["input"][-1]["output"])["comments"] == ["Source is KAGE"]
    assert json.loads(feedback["input"][1]["content"])["video"]["comments"] == ["Source is KAGE"]
    assert result.classification.original_song_names == ["KAGE"]
    assert len(result.llm_metadata["stages"]) == 3
    assert result.llm_metadata["comment_context"]["comments"] == ["Source is KAGE"]
    assert result.llm_metadata["comment_context"]["requested"] is True


@pytest.mark.parametrize("gate", ["sufficient", "disabled", "no_video_id", "not_requested"])
async def test_comments_do_not_add_calls_when_unneeded(settings, tdb, respx_mock, gate):
    youtube = SimpleNamespace(get_video_comments=MagicMock())
    settings.ingestion_fetch_comments = gate != "disabled"
    route = responses(respx_mock, extraction(), Decision(action="review", reason="Unknown"))
    result = await OpenAIExtractor(settings, tdb, youtube_client=youtube).find_match(
        title="Recording",
        description="Title: Recording\nCircle: Creator\nOriginal: Source"
        if gate == "sufficient"
        else "",
        duration_seconds=300,
        youtube_video_id=None if gate == "no_video_id" else "abcdefghijk",
    )
    assert route.call_count == 2
    youtube.get_video_comments.assert_not_called()
    payload = json.loads(route.calls[0].request.content)
    assert ("tools" in payload) == (gate == "not_requested")
    assert result.llm_metadata["comment_context"]["requested"] is False


@pytest.mark.parametrize("failure", ["unavailable", "timeout", "exception"])
async def test_comment_failure_finishes_with_explicit_empty_context(
    settings, tdb, respx_mock, monkeypatch, failure
):
    youtube = SimpleNamespace(get_video_comments=MagicMock(return_value=[]))
    if failure == "exception":
        youtube.get_video_comments.side_effect = RuntimeError("Network failed")
    elif failure == "timeout":
        monkeypatch.setattr("lotad.agents.openai_extractor.COMMENT_TIMEOUT_SECONDS", 0)
    route = respx_mock.post(OPENAI_URL).mock(
        side_effect=[
            httpx.Response(200, json=comment_request()),
            httpx.Response(200, json=completion(extraction())),
            httpx.Response(200, json=completion(Decision(action="review", reason="Insufficient"))),
        ]
    )
    result = await find(OpenAIExtractor(settings, tdb, youtube_client=youtube))
    assert route.call_count == 3 and not _can_auto_ingest(result)
    assert result.llm_metadata["comment_context"]["comments"] == []
    assert result.llm_metadata["comment_context"]["status"] == (
        "timeout" if failure == "timeout" else "unavailable"
    )


@pytest.mark.parametrize("failure", ["unknown_tool", "extra_args", "repeated", "truncated"])
async def test_invalid_comment_calls_stop_before_catalog_decisions(
    settings, tdb, respx_mock, failure
):
    youtube = SimpleNamespace(get_video_comments=MagicMock(return_value=["Evidence"]))
    first = comment_request()
    if failure == "unknown_tool":
        first = comment_request(name="arbitrary_query")
    elif failure == "extra_args":
        first = comment_request(arguments=json.dumps({"reason": "missing", "video_id": "other"}))
    elif failure == "truncated":
        first["status"] = "incomplete"
    route = respx_mock.post(OPENAI_URL).mock(
        side_effect=[httpx.Response(200, json=first), httpx.Response(200, json=comment_request())]
    )
    with pytest.raises(MetadataProviderError):
        await find(OpenAIExtractor(settings, tdb, youtube_client=youtube))
    assert route.call_count == (2 if failure == "repeated" else 1)
    assert youtube.get_video_comments.call_count == (1 if failure == "repeated" else 0)
    tdb.search_songs.assert_not_called()


async def test_comment_context_is_bounded_and_reasoning_is_not_persisted(settings, tdb, respx_mock):
    settings.openai_reasoning_effort = "low"
    youtube = SimpleNamespace(get_video_comments=MagicMock(return_value=["x" * 5000] * 20))
    first = comment_request()
    first["output"].insert(0, {"type": "reasoning", "encrypted_content": "INTERNAL_STATE"})
    route = respx_mock.post(OPENAI_URL).mock(
        side_effect=[
            httpx.Response(200, json=first),
            httpx.Response(200, json=completion(extraction())),
            httpx.Response(200, json=completion(Decision(action="review", reason="Unknown"))),
        ]
    )
    result = await find(OpenAIExtractor(settings, tdb, youtube_client=youtube))
    comments = result.llm_metadata["comment_context"]["comments"]
    assert sum(map(len, comments)) == 12000 and max(map(len, comments)) == 2000
    assert json.loads(route.calls[0].request.content)["include"] == ["reasoning.encrypted_content"]
    assert b"INTERNAL_STATE" in route.calls[1].request.content
    assert "INTERNAL_STATE" not in result.model_dump_json()


async def test_live_feedback_uses_winning_request_and_overrides_candidate_order(
    settings, tdb, respx_mock
):
    from pathlib import Path

    from lotad.agents.shared_prompts import prompt_text

    tdb.search_songs.return_value = [
        SongDetail(id=1, name="Source theme", songType="Original", artistString="ZUN"),
        SongDetail(id=2, name="蛍狩り", lengthSeconds=301, artistString="Escarmew"),
    ]
    route = responses(
        respx_mock,
        extraction(),
        Decision(action="match", matches=["song:2"], reason="Recording and arranger agree"),
    )
    result = await find(OpenAIExtractor(settings, tdb))
    assert result.best_match.touhoudb_id == 2 and _can_auto_ingest(result)
    assert result.decision.action == "match"
    payload = json.loads(route.calls[0].request.content)
    matrix = Matrix.model_validate_json(
        (Path(__file__).parents[1] / "benchmarks/ingestion/matrix.json").read_text()
    )
    model = next(m for m in matrix.models if m.name == "luna")
    assert payload == build_request(
        model,
        "none",
        prompt_text("simplified"),
        payload["input"][1]["content"],
        Extraction,
        4096,
        True,
    )
    assert payload["reasoning"] == {"effort": "none"} and payload["store"] is False
    second = json.loads(route.calls[1].request.content)
    evidence = json.loads(second["input"][1]["content"])
    assert [c["key"] for c in evidence["candidates"]] == ["song:1", "song:2"]
    assert evidence["extraction"]["song_title"] == "蛍狩り"
    assert result.llm_metadata["stages"][0]["usage"]["input_tokens_details"]["cached_tokens"] == 20
    assert "test-openai-key" not in json.dumps(result.model_dump())
    assert "output" not in result.llm_metadata["stages"][0]


@pytest.mark.parametrize("action", ["review", "stub", "exclude"])
async def test_nonmatch_decisions_clear_old_match_and_never_auto_ingest(
    settings, tdb, respx_mock, action
):
    extracted = extraction(video_type="preview") if action == "exclude" else extraction()
    route = responses(respx_mock, extracted, Decision(action=action, reason="Needs this outcome"))
    result = await find(OpenAIExtractor(settings, tdb))
    assert route.call_count == 2
    assert not _can_auto_ingest(result) and result.best_match is None
    assert result.decision.action == action
    old = {
        "llm_match": {"best_match": {"touhoudb_id": 999}},
        "llm_classification": {"song_title": "stale"},
    }
    old.update(_enrichment_data(result))
    assert old["llm_match"]["best_match"] is None
    assert old["llm_match"]["decision"]["action"] == action
    assert old["llm_classification"]["song_title"] == extracted.song_title
    if action == "exclude":
        tdb.search_songs.assert_not_called()
        tdb.search_artists.assert_not_called()


@pytest.mark.parametrize("selection", [["song:999"], ["album:1"], ["song:1", "song:2"]])
async def test_invalid_feedback_cannot_fall_back_to_a_catalog_match(
    settings, tdb, respx_mock, selection
):
    tdb.search_songs.return_value = [SongDetail(id=i, name="蛍狩り") for i in [1, 2]]
    responses(
        respx_mock,
        extraction(),
        Decision(action="match", matches=selection, reason="bad selection"),
    )
    result = await find(OpenAIExtractor(settings, tdb))
    assert result.decision.action == "review" and result.best_match is None
    assert result.llm_metadata["proposed_decision"]["matches"] == selection
    assert not _can_auto_ingest(result)


async def test_unsupported_stub_and_unknown_are_review(settings, tdb, respx_mock):
    responses(respx_mock, extraction(video_type="unknown"), Decision(action="stub", reason="guess"))
    result = await find(OpenAIExtractor(settings, tdb))
    assert result.decision.action == "review" and result.video_type == VideoType.UNKNOWN
    tdb.search_songs.assert_not_called()


@pytest.mark.parametrize("partial", [False, True])
async def test_album_ids_and_missing_catalog_tracks_stay_manual(settings, tdb, respx_mock, partial):
    tracks = [
        {"song": {"id": 11, "name": "First"}},
        {"song": None if partial else {"id": 12, "name": "Second"}},
    ]
    tdb.search_albums.return_value = [AlbumDetail(id=1, name="Album", tracks=tracks)]
    responses(
        respx_mock,
        extraction(video_type="full_album", album_title="Album"),
        Decision(action="match", matches=["album:1"], reason="album"),
    )
    result = await find(OpenAIExtractor(settings, tdb))
    assert not _can_auto_ingest(result)
    if partial:
        assert result.decision.action == "review" and not result.album_track_touhoudb_ids
    else:
        assert result.best_match.touhoudb_id == 1
        assert result.album_track_touhoudb_ids == [11, 12]
    tdb.search_songs.assert_not_called()


async def test_composite_keeps_selected_order_and_timestamps_for_wizard(
    settings, tdb, respx_mock, monkeypatch
):
    from io import StringIO

    from rich.console import Console

    tdb.search_songs.side_effect = [
        [SongDetail(id=11, name="First")],
        [SongDetail(id=22, name="Second")],
    ]
    extracted = extraction(
        video_type="composite_tracks",
        tracks=[
            {"title": "First", "timestamp_seconds": 0},
            {"title": "Second", "timestamp_seconds": 180},
        ],
    )
    responses(
        respx_mock,
        extracted,
        Decision(action="match", matches=["song:11", "song:22"], reason="both recordings"),
    )
    result = await find(OpenAIExtractor(settings, tdb))
    assert not _can_auto_ingest(result)
    assert [r.best_match.touhoudb_id for r in result.track_results] == [11, 22]
    ingest = AsyncMock()
    output = StringIO()
    monkeypatch.setattr(_wizards, "console", Console(file=output, width=120))

    def choose(*args, **kwargs):
        # The selected catalog entries must be visible before accepting the match.
        shown = output.getvalue()
        assert "1. First  https://touhoudb.com/S/11" in shown
        assert "2. Second  https://touhoudb.com/S/22" in shown
        assert (
            shown.index("https://touhoudb.com/S/11")
            < shown.index("https://touhoudb.com/S/22")
            < shown.index("[1] Accept")
        )
        return "1"

    monkeypatch.setattr(_wizards, "_do_ingest_composite", ingest)
    monkeypatch.setattr(_wizards.click, "prompt", choose)
    monkeypatch.setattr(
        _wizards, "_prompt_timestamp_mode", lambda count, hint_timestamps: hint_timestamps
    )
    await _wizards._resolve_ingest_failed(
        1, {"task": {"data": _enrichment_data(result)}, "video": None}
    )
    assert ingest.await_args.args[3] == [11, 22]
    assert ingest.await_args.kwargs["hint_timestamps"] == [0, 180]


@pytest.mark.parametrize("stage", ["extraction", "feedback"])
async def test_truncated_response_never_creates_a_decision(settings, tdb, respx_mock, stage):
    incomplete = httpx.Response(
        200,
        json=completion(
            extraction(), status="incomplete", incomplete_details={"reason": "max_output_tokens"}
        ),
    )
    route = respx_mock.post(OPENAI_URL).mock(
        side_effect=(
            [httpx.Response(200, json=completion(extraction()))] if stage == "feedback" else []
        )
        + [incomplete]
    )
    with pytest.raises(MetadataProviderError, match="incomplete or truncated"):
        await find(OpenAIExtractor(settings, tdb))
    assert route.call_count == (2 if stage == "feedback" else 1)


@pytest.mark.parametrize("status", [400, 401, 403, 404, 429, 500])
async def test_provider_rejections_are_not_retried_or_treated_as_no_match(
    settings, tdb, respx_mock, status
):
    route = respx_mock.post(OPENAI_URL).respond(
        status, json={"error": {"message": "Denied test-openai-key"}}
    )
    with pytest.raises(MetadataProviderError) as caught:
        await find(OpenAIExtractor(settings, tdb))
    assert caught.value.http_status == status and "test-openai-key" not in str(caught.value)
    assert route.call_count == 1
    tdb.search_songs.assert_not_called()


async def test_artist_fallbacks_and_role_evidence(settings, tdb, respx_mock):
    tdb.search_artists.side_effect = [
        [SimpleNamespace(id=10, name="Circle", additionalNames="")],
        [SimpleNamespace(id=20, name="Escarmew", additionalNames="")],
    ]
    song = SongDetail(
        id=2,
        name="蛍狩り",
        artists=[
            {
                "artist": {"id": 20, "name": "Escarmew", "additionalNames": "Alias"},
                "roles": "Default",
                "effectiveRoles": "Arranger",
            }
        ],
    )
    tdb.search_songs.side_effect = [[], [song]]
    responses(
        respx_mock,
        extraction(circle_name="Circle"),
        Decision(action="match", matches=["song:2"], reason="creator agrees"),
    )
    result = await find(OpenAIExtractor(settings, tdb))
    assert [c.kwargs["artist_id"] for c in tdb.search_songs.await_args_list] == [10, 20]
    assert result.best_match.touhoudb_id == 2
    candidate = catalog_candidate(song)
    assert candidate.artist_credits == ["Escarmew: Arranger"] and candidate.artist_aliases == [
        "Alias"
    ]


async def test_backend_selection_and_legacy_client_cleanup(settings, tdb):
    async with ingestion_extractor(settings, tdb) as extractor:
        assert isinstance(extractor, OpenAIExtractor)
        assert not isinstance(extractor, ClaudeExtractor)
    legacy = settings.model_copy(
        update={
            "ingestion_llm_backend": "claude_legacy",
            "anthropic_api_key": "claude-key",
            "openai_api_key": "",
        }
    )
    client = AsyncMock()
    async with ingestion_extractor(legacy, tdb) as extractor:
        assert type(extractor) is ClaudeExtractor
        extractor._client = client
    client.close.assert_awaited_once()


async def test_custom_prompts_are_explicit_and_hashed(settings, tdb, respx_mock, tmp_path):
    path = tmp_path / "prompt.txt"
    path.write_text("Extract metadata 日本語. Return JSON.", encoding="utf-8")
    settings.ingestion_extraction_prompt_path = path
    route = responses(respx_mock, extraction(), Decision(action="review", reason="uncertain"))
    result = await find(OpenAIExtractor(settings, tdb))
    assert json.loads(route.calls[0].request.content)["input"][0]["content"] == path.read_text(
        encoding="utf-8"
    )
    assert result.llm_metadata["stages"][0]["prompt_hash"]


@pytest.mark.parametrize("action", ["review", "exclude"])
def test_preview_wizard_does_not_offer_or_accept_stub_creation(monkeypatch, action):
    classification = VideoClassification(video_type=VideoType.PREVIEW).model_dump(mode="json")
    data = {
        "llm_classification": classification,
        "llm_match": {
            "classification": classification,
            "decision": {"action": action, "reason": "XFD"},
            "llm_metadata": {
                "comment_context": {"requested": True, "status": "unavailable", "comments": []}
            },
        },
    }
    stub = AsyncMock()
    monkeypatch.setattr(_wizards, "_do_ingest_stub", stub)
    monkeypatch.setattr(_wizards, "get_engine", MagicMock(side_effect=AssertionError("No writes")))

    @click.command()
    def wizard():
        asyncio.run(_wizards._resolve_ingest_failed(1, {"task": {"data": data}, "video": None}))

    result = CliRunner().invoke(wizard, input="2\nq\n")
    assert result.exit_code == 0 and "Correct the classification first" in " ".join(
        result.output.split()
    )
    stub.assert_not_called()
    lines = []
    _render_ingest_failed_section(lines, data, None, {"llm_enriched_at": None}, 1)
    assert "Recommendation: " + action in "\n".join(lines)
    assert "to insert stub" not in "\n".join(lines)
    assert "Comments: unavailable (0 supplied)" in "\n".join(lines)


@pytest.mark.parametrize("action", ["match", "review", "stub", "exclude", "http429"])
async def test_enrich_saves_all_feedback_outcomes_without_pipeline_writes(
    settings, tdb, respx_mock, monkeypatch, action
):
    import importlib
    from datetime import UTC, datetime

    cli = importlib.import_module("lotad.cli.tasks.enrich")
    extracted = extraction(video_type="preview") if action == "exclude" else extraction()
    if action == "http429":
        respx_mock.post(OPENAI_URL).respond(
            429, json={"error": {"message": "No credits remaining"}}
        )
    else:
        if action == "match":
            tdb.search_songs.return_value = [SongDetail(id=2, name="蛍狩り")]
        responses(
            respx_mock,
            extracted,
            Decision(
                action=action,
                matches=["song:2"] if action == "match" else [],
                reason="outcome evidence",
            ),
        )
    task = {
        "id": 1,
        "task_type": "INGEST_FAILED",
        "status": "OPEN",
        "related_video_id": 2,
        "data": {"playlist_db_id": 3},
    }
    engine = MagicMock()
    connection = engine.connect.return_value.__enter__.return_value
    connection.execute.return_value.scalar_one_or_none.return_value = None
    connection.execute.return_value.mappings.return_value.all.return_value = []
    connection.execute.return_value.mappings.return_value.one_or_none.return_value = {
        "video_id": "abcdefghijk",
        "title": "Video",
        "description": "Description",
        "published_at": datetime(2019, 12, 11, tzinfo=UTC),
    }
    merge = MagicMock()
    monkeypatch.setattr(cli, "get_settings", lambda: settings)
    monkeypatch.setattr(cli, "get_engine", lambda: engine)
    monkeypatch.setattr(cli.manager, "get_task", lambda *a: task)
    monkeypatch.setattr(cli.manager, "merge_task_data", merge)
    pipeline = MagicMock()
    pipeline.return_value.__aenter__.return_value.ingest_video = AsyncMock(return_value=True)
    resolve = MagicMock()
    monkeypatch.setattr(cli.manager, "resolve_ingest_failed", resolve)
    monkeypatch.setattr(cli, "IngestPipeline", pipeline)
    monkeypatch.setattr(cli, "YouTubeClient", lambda *a: None)
    monkeypatch.setattr(cli.asyncio, "sleep", AsyncMock())

    @asynccontextmanager
    async def catalog(*a):
        yield tdb

    monkeypatch.setattr(cli.TouhouDBClient, "from_settings", catalog)
    if action == "http429":
        with pytest.raises(click.ClickException, match="No credits remaining"):
            await _run_enrich(task_id=1, enrich_all=False, dry_run=False, limit=1)
        merge.assert_not_called()
        resolve.assert_not_called()
        pipeline.assert_not_called()
        return
    await _run_enrich(task_id=1, enrich_all=False, dry_run=False, limit=1)
    sent = json.loads(respx_mock.calls[0].request.content)
    assert json.loads(sent["input"][1]["content"])["published_date"] == "2019-12-11"
    saved = merge.call_args.args[2]
    assert saved["llm_match"]["decision"]["action"] == action
    assert saved["llm_match"]["llm_metadata"]["model"] == "gpt-6-luna"
    if action == "match":
        pipeline.assert_called_once()
        resolve.assert_called_once()
        assert pipeline.return_value.__aenter__.return_value.ingest_video.await_args.kwargs[
            "bulk_match"
        ] == {"abcdefghijk": 2}
    else:
        pipeline.assert_not_called()
        resolve.assert_not_called()


def corrected_decision(field, value, **kwargs):
    return FeedbackDecision(
        action="review",
        reason="Correct the supplied metadata first",
        corrections=[
            {"field": field, "value": value, "evidence": "Explicit supplied track credit"}
        ],
        **kwargs,
    )


@pytest.mark.parametrize("final_id", [2, 1])
async def test_repair_retrieves_again_and_accepts_only_final_pool(
    settings, tdb, respx_mock, final_id
):
    tdb.search_songs.side_effect = [
        [SongDetail(id=1, name="Old title")],
        [SongDetail(id=2, name="Correct title")],
    ]
    route = respx_mock.post(OPENAI_URL).mock(
        side_effect=[
            httpx.Response(200, json=completion(extraction(song_title="Old title"))),
            httpx.Response(200, json=completion(corrected_decision("song_title", "Correct title"))),
            httpx.Response(
                200,
                json=completion(
                    Decision(action="match", matches=[f"song:{final_id}"], reason="Final evidence")
                ),
            ),
        ]
    )
    result = await find(OpenAIExtractor(settings, tdb))
    assert result.classification.song_title == "Correct title"
    assert _enrichment_data(result)["llm_classification"]["song_title"] == "Correct title"
    assert tdb.search_songs.await_args_list[0].args == ("Old title",)
    assert tdb.search_songs.await_args_list[1].args == ("Correct title",)
    evidence = json.loads(json.loads(route.calls[2].request.content)["input"][1]["content"])
    assert [c["key"] for c in evidence["candidates"]] == ["song:2"]
    assert (
        result.llm_metadata["metadata_repair"]["original_extraction"]["song_title"] == "Old title"
    )
    if final_id == 2:
        assert result.best_match.touhoudb_id == 2 and _can_auto_ingest(result)
    else:
        assert result.decision.action == "review" and result.best_match is None


@pytest.mark.parametrize(
    "field,value,repeat",
    [
        ("arranger_names", ["Yuutou"], True),
        ("original_song_names", ["Source"], False),
    ],
)
async def test_repaired_stub_metadata_reaches_manual_ingestion(
    settings, tdb, respx_mock, field, value, repeat
):
    start = extraction(**{field: []})
    respx_mock.post(OPENAI_URL).mock(
        side_effect=[
            httpx.Response(200, json=completion(start)),
            httpx.Response(200, json=completion(corrected_decision(field, value))),
            httpx.Response(
                200, json=completion(Decision(action="stub", reason="Supported recording"))
            ),
        ]
    )
    result = await find(OpenAIExtractor(settings, tdb))
    assert result.decision.action == "stub" and not _can_auto_ingest(result)
    assert _enrichment_data(result)["llm_classification"][field] == value
    assert result.llm_metadata["metadata_repair"]["retrieval_repeated"] == repeat
    assert tdb.search_songs.await_count == (2 if repeat else 1)


@pytest.mark.parametrize(
    "field,value",
    [
        ("arranger_names", "Yuutou"),
        ("is_original_composition", "false"),
        ("video_type", None),
    ],
)
async def test_invalid_correction_preserves_original_and_requires_review(
    settings, tdb, respx_mock, field, value
):
    start = extraction()
    route = responses(respx_mock, start, corrected_decision(field, value))
    result = await find(OpenAIExtractor(settings, tdb))
    assert result.classification.song_title == start.song_title
    assert result.classification.arranger_names == start.arranger_names
    assert result.decision.action == "review" and not _can_auto_ingest(result)
    assert result.llm_metadata["metadata_repair"]["status"] == "rejected"
    assert route.call_count == 2


async def test_duplicate_corrections_are_rejected(settings, tdb, respx_mock):
    proposal = corrected_decision("song_title", "New")
    proposal.corrections.append(proposal.corrections[0])
    route = responses(respx_mock, extraction(), proposal)
    result = await find(OpenAIExtractor(settings, tdb))
    assert result.llm_metadata["metadata_repair"]["status"] == "rejected"
    assert route.call_count == 2 and not _can_auto_ingest(result)


async def test_album_classification_can_be_repaired_without_auto_ingesting(
    settings, tdb, respx_mock
):
    album = AlbumDetail(
        id=7,
        name="EP",
        tracks=[
            {"song": {"id": 11, "name": "One"}},
            {"song": {"id": 12, "name": "Two"}},
        ],
    )
    tdb.search_albums.return_value = [album]
    start = extraction(
        video_type="composite_tracks", album_title="EP", tracks=[{"title": "One"}, {"title": "Two"}]
    )
    route = respx_mock.post(OPENAI_URL).mock(
        side_effect=[
            httpx.Response(200, json=completion(start)),
            httpx.Response(200, json=completion(corrected_decision("video_type", "full_album"))),
            httpx.Response(
                200,
                json=completion(
                    Decision(action="match", matches=["album:7"], reason="Complete EP")
                ),
            ),
        ]
    )
    result = await find(OpenAIExtractor(settings, tdb))
    assert result.video_type == VideoType.FULL_ALBUM and not _can_auto_ingest(result)
    assert result.album_track_touhoudb_ids == [11, 12]
    evidence = json.loads(json.loads(route.calls[1].request.content)["input"][1]["content"])
    assert [t["title"] for t in evidence["album_tracklists"]["album:7"]] == ["One", "Two"]


@pytest.mark.parametrize("repair", [False, True])
async def test_feedback_can_select_hydrated_album_song(settings, tdb, respx_mock, repair):
    tdb.search_albums.return_value = [
        AlbumDetail(
            id=10,
            name="Release",
            tracks=[{"song": {"id": 11, "name": "Song"}}],
        )
    ]
    tdb.get_song.return_value = SongDetail(id=11, name="Song", lengthSeconds=301)
    start = extraction(song_title="Wrong" if repair else "Song", album_title="Release")
    replies = [httpx.Response(200, json=completion(start))]
    if repair:
        replies.append(
            httpx.Response(200, json=completion(corrected_decision("song_title", "Song")))
        )
    replies.append(
        httpx.Response(
            200,
            json=completion(
                Decision(action="match", matches=["song:11"], reason="Title and recording context")
            ),
        )
    )
    route = respx_mock.post(OPENAI_URL).mock(side_effect=replies)
    result = await find(OpenAIExtractor(settings, tdb))
    assert result.decision.action == "match" and _can_auto_ingest(result)
    assert result.best_match.touhoudb_id == 11 and result.classification.song_title == "Song"
    evidence = json.loads(json.loads(route.calls[-1].request.content)["input"][1]["content"])
    assert {c["key"] for c in evidence["candidates"]} == {"album:10", "song:11"}
    assert result.llm_metadata["searches"][-1]["source"] == "album_track"
    if repair:
        assert result.llm_metadata["metadata_repair"]["retrieval_repeated"] is True


@pytest.mark.parametrize("failure", ["corrections", "truncated", "retrieval"])
async def test_failed_final_revalidation_never_returns_a_match(settings, tdb, respx_mock, failure):
    final = (
        completion(corrected_decision("song_title", "Again"))
        if failure == "corrections"
        else completion(Decision(action="review", reason="Unknown"), status="incomplete")
    )
    respx_mock.post(OPENAI_URL).mock(
        side_effect=[
            httpx.Response(200, json=completion(extraction())),
            httpx.Response(200, json=completion(corrected_decision("song_title", "Corrected"))),
            httpx.Response(200, json=final),
        ]
    )
    if failure == "retrieval":
        tdb.search_songs.side_effect = [[], httpx.ReadTimeout("catalog failed")]
    with pytest.raises(httpx.ReadTimeout if failure == "retrieval" else MetadataProviderError):
        await find(OpenAIExtractor(settings, tdb))


async def test_repairs_can_be_disabled(settings, tdb, respx_mock):
    settings.ingestion_feedback_repairs = False
    route = responses(respx_mock, extraction(), Decision(action="review", reason="Manual"))
    result = await find(OpenAIExtractor(settings, tdb))
    payload = json.loads(route.calls[1].request.content)
    assert "corrections" not in payload["text"]["format"]["schema"]["properties"]
    assert result.llm_metadata["metadata_repair"] == {"enabled": False}


def artist_request(names=None, **changes):
    item = {
        "type": "function_call",
        "call_id": "artists-1",
        "name": "lookup_artist_identities",
        "arguments": json.dumps({"names": names or ["Like a rabbit"]}),
    }
    item.update(changes)
    return completion(extraction(), output=[item])


async def test_artist_context_supports_repair_and_survives_final_retrieval(
    settings, tdb, respx_mock
):
    from lotad.ingestion.touhoudb_models import ArtistDetail

    async def search(name, **kwargs):
        if kwargs.get("max_attempts") == 1:
            return [
                ArtistDetail(
                    id=9, name="Like a rabbit", artistType="Circle", additionalNames="Alias"
                )
            ]
        return []

    tdb.search_artists.side_effect = search
    tdb.search_songs.side_effect = [[], [SongDetail(id=44, name="Song")]]
    patch = corrected_decision("song_title", "Song")
    patch.corrections.extend(corrected_decision("circle_name", "Like a rabbit").corrections)
    route = respx_mock.post(OPENAI_URL).mock(
        side_effect=[
            httpx.Response(
                200, json=completion(extraction(song_title="Like a rabbit", circle_name="Song"))
            ),
            httpx.Response(200, json=artist_request()),
            httpx.Response(200, json=completion(patch)),
            httpx.Response(
                200,
                json=completion(
                    Decision(action="match", matches=["song:44"], reason="Title and circle agree")
                ),
            ),
        ]
    )
    result = await find(OpenAIExtractor(settings, tdb))
    context = result.llm_metadata["artist_context"]
    assert context["requested"] and context["results"][0]["status"] == "found"
    assert context["results"][0]["artists"][0]["artist_type"] == "Circle"
    assert result.classification.circle_name == "Like a rabbit" and _can_auto_ingest(result)
    payloads = [json.loads(call.request.content) for call in route.calls]
    assert payloads[1]["tools"][0]["name"] == "lookup_artist_identities"
    assert payloads[2]["tool_choice"] == "none"
    assert payloads[2]["input"][-1]["call_id"] == "artists-1"
    assert json.loads(payloads[3]["input"][1]["content"])["artist_lookups"] == context["results"]
    assert "tools" not in payloads[3]
    assert [
        c.kwargs for c in tdb.search_artists.await_args_list if c.kwargs.get("max_attempts")
    ] == [{"max_results": 3, "max_attempts": 1}]


@pytest.mark.parametrize("failure", ["empty", "http", "timeout", "circuit", "invalid"])
async def test_artist_lookup_failure_is_explicit_to_model_and_task(
    settings, tdb, respx_mock, monkeypatch, failure
):
    from lotad.ingestion.http_client import CircuitBreakerOpen

    if failure == "http":
        response = httpx.Response(
            429, request=httpx.Request("GET", "https://touhoudb.com/api/artists")
        )
        tdb.search_artists.side_effect = httpx.HTTPStatusError(
            "rate limited", request=response.request, response=response
        )
    elif failure == "timeout":

        async def slow(*args, **kwargs):
            await asyncio.sleep(10)

        tdb.search_artists.side_effect = slow
        monkeypatch.setattr("lotad.agents.touhoudb_artist_context.ARTIST_LOOKUP_TIMEOUT", 0.001)
    elif failure == "circuit":
        tdb.search_artists.side_effect = CircuitBreakerOpen("unavailable")
    elif failure == "invalid":
        tdb.search_artists.side_effect = ValueError("malformed response")
    route = respx_mock.post(OPENAI_URL).mock(
        side_effect=[
            httpx.Response(200, json=completion(extraction(arranger_names=[]))),
            httpx.Response(200, json=artist_request()),
            httpx.Response(
                200, json=completion(Decision(action="review", reason="Uncertain identity"))
            ),
        ]
    )
    result = await find(OpenAIExtractor(settings, tdb))
    supplied = json.loads(json.loads(route.calls[2].request.content)["input"][-1]["output"])[
        "results"
    ][0]
    assert supplied == result.llm_metadata["artist_context"]["results"][0]
    tdb.search_artists.assert_awaited_once_with("Like a rabbit", max_results=3, max_attempts=1)
    if failure == "empty":
        assert supplied["status"] == "not_found" and supplied["artists"] == []
    else:
        assert supplied["status"] == "unavailable" and "artists" not in supplied
        assert supplied["error"]
    assert result.decision.action == "review"
    lines = []
    _render_ingest_failed_section(lines, _enrichment_data(result), None, {}, 1)
    assert supplied["status"] in "\n".join(lines)


@pytest.mark.parametrize("kind", ["too_many", "wrong_tool", "missing_id", "repeated"])
async def test_artist_tool_budget_and_arguments_are_enforced(settings, tdb, respx_mock, kind):
    first = artist_request()
    if kind == "too_many":
        first = artist_request(["A", "B", "C"])
    elif kind == "wrong_tool":
        first = artist_request(name="run_sql")
    elif kind == "missing_id":
        first = artist_request(call_id="")
    respx_mock.post(OPENAI_URL).mock(
        side_effect=[
            httpx.Response(200, json=completion(extraction(arranger_names=[]))),
            httpx.Response(200, json=first),
            httpx.Response(200, json=artist_request()),
        ]
    )
    with pytest.raises(MetadataProviderError):
        await find(OpenAIExtractor(settings, tdb))
    assert tdb.search_artists.await_count == (1 if kind == "repeated" else 0)


@pytest.mark.parametrize(
    "circle,query",
    [
        ("暁Records (Akatsuki Records)", "暁Records"),
        ("(Named) Circle", "Circle"),
        ("Circle (日本語)", "Circle (日本語)"),
        ("(Only Name)", "(Only Name)"),
    ],
)
async def test_circle_query_normalization_preserves_extraction_with_lookup_disabled(
    settings, tdb, respx_mock, circle, query
):
    settings.ingestion_artist_lookup = False
    route = responses(
        respx_mock,
        extraction(arranger_names=[], circle_name=circle),
        Decision(action="review", reason="Unclear"),
    )
    result = await find(OpenAIExtractor(settings, tdb))
    assert "tools" not in json.loads(route.calls[1].request.content)
    assert result.llm_metadata["artist_context"]["offered"] is False
    tdb.search_artists.assert_awaited_once_with(query, max_results=3)
    assert result.classification.circle_name == circle
    request = json.loads(route.calls[1].request.content)
    feedback_evidence = json.loads(request["input"][1]["content"])
    assert feedback_evidence["extraction"]["circle_name"] == circle
    lines = []
    _render_ingest_failed_section(lines, _enrichment_data(result), None, {}, 1)
    assert "Artist lookup: disabled" in "\n".join(lines)


async def test_artist_alias_correction_can_produce_a_manual_stub(settings, tdb, respx_mock):
    from lotad.ingestion.touhoudb_models import ArtistDetail

    # Synthetic alias evidence, independent of live catalog names.
    tdb.search_artists.return_value = [
        ArtistDetail(
            id=9, name="Catalog Artist", additionalNames="Credited Alias", artistType="Producer"
        )
    ]
    correction = corrected_decision("arranger_names", ["Catalog Artist"])
    correction.corrections[
        0
    ].evidence = "Upload credits Arranger: Credited Alias; supplied artist 9 lists that alias."
    route = respx_mock.post(OPENAI_URL).mock(
        side_effect=[
            httpx.Response(200, json=completion(extraction(arranger_names=["Credited Alias"]))),
            httpx.Response(200, json=artist_request(["Credited Alias"])),
            httpx.Response(200, json=completion(correction)),
            httpx.Response(
                200,
                json=completion(
                    Decision(action="stub", reason="Supported title, creator and source credits")
                ),
            ),
        ]
    )
    result = await OpenAIExtractor(settings, tdb).find_match(
        title="Recording",
        description="Title: 蛍狩り\nArranger: Credited Alias\nOriginal: Source theme",
        duration_seconds=301,
        channel_name="Catalog Artist",
    )
    assert result.decision.action == "stub" and not _can_auto_ingest(result)
    assert _enrichment_data(result)["llm_classification"]["arranger_names"] == ["Catalog Artist"]
    assert result.llm_metadata["metadata_repair"]["retrieval_repeated"] is True
    requests = [json.loads(call.request.content) for call in route.calls]
    assert requests[1]["prompt_cache_key"].startswith("lotad-artists-")
    assert requests[1]["prompt_cache_key"] == requests[2]["prompt_cache_key"]
    final = json.loads(requests[3]["input"][1]["content"])
    assert final["extraction"]["arranger_names"] == ["Catalog Artist"]
    assert final["artist_lookups"][0]["artists"][0]["id"] == 9


@pytest.mark.parametrize("status", [429, 503])
async def test_optional_artist_search_uses_one_http_attempt(settings, status):
    from lotad.agents.touhoudb_artist_context import artist_context
    from lotad.ingestion.touhoudb_client import TouhouDBClient

    attempts = []

    def respond(request):
        attempts.append(request)
        assert "max_attempts" not in request.url.params
        return httpx.Response(status)

    tdb = TouhouDBClient(settings)
    async with httpx.AsyncClient(
        base_url="https://touhoudb.com/api", transport=httpx.MockTransport(respond)
    ) as http:
        tdb._http = http
        result = await artist_context(tdb, "Baba")
    assert len(attempts) == 1
    assert result["status"] == "unavailable" and result["http_status"] == status


async def test_comments_lookup_and_repair_share_evidence_without_saving_reasoning(
    settings, tdb, respx_mock
):
    from lotad.ingestion.touhoudb_models import ArtistDetail

    settings.openai_reasoning_effort = "low"
    youtube = SimpleNamespace(get_video_comments=MagicMock(return_value=["Original: KAGE"]))

    async def artists(name, **kwargs):
        return (
            [ArtistDetail(id=8, name=name, artistType="Producer")]
            if kwargs.get("max_attempts")
            else []
        )

    tdb.search_artists.side_effect = artists
    lookup = artist_request(["Wookywok", "Wookywok"])
    lookup["output"].insert(0, {"type": "reasoning", "encrypted_content": "opaque-reasoning"})
    route = respx_mock.post(OPENAI_URL).mock(
        side_effect=[
            httpx.Response(200, json=comment_request()),
            httpx.Response(
                200, json=completion(extraction(arranger_names=[], original_song_names=["KAGE"]))
            ),
            httpx.Response(200, json=lookup),
            httpx.Response(
                200, json=completion(corrected_decision("arranger_names", ["Wookywok"]))
            ),
            httpx.Response(
                200,
                json=completion(
                    Decision(action="stub", reason="Music authorship and source credited")
                ),
            ),
        ]
    )
    result = await find(OpenAIExtractor(settings, tdb, youtube_client=youtube))
    payloads = [json.loads(call.request.content) for call in route.calls]
    assert payloads[2]["include"] == ["reasoning.encrypted_content"]
    assert any(i.get("type") == "reasoning" for i in payloads[3]["input"])
    final = json.loads(payloads[4]["input"][1]["content"])
    assert final["video"]["comments"] == ["Original: KAGE"]
    assert final["artist_lookups"][0]["status"] == "found"
    assert final["extraction"]["arranger_names"] == ["Wookywok"]
    assert len(result.llm_metadata["stages"]) == 5
    assert "opaque-reasoning" not in result.model_dump_json()
    assert sum(c.kwargs.get("max_attempts") == 1 for c in tdb.search_artists.await_args_list) == 1
    assert result.decision.action == "stub" and not _can_auto_ingest(result)


async def test_unchanged_correction_does_not_add_a_model_call(settings, tdb, respx_mock):
    route = responses(respx_mock, extraction(), corrected_decision("song_title", "蛍狩り"))
    result = await find(OpenAIExtractor(settings, tdb))
    assert route.call_count == 2
    assert result.llm_metadata["metadata_repair"]["status"] == "no_change"


@pytest.mark.parametrize("repairs", [False, True])
@pytest.mark.parametrize("lookup", [False, True])
async def test_effective_prompts_match_stage_capabilities(
    settings, tdb, respx_mock, repairs, lookup
):
    from importlib.resources import files

    from lotad.agents.shared_prompts import prompt_text
    from lotad.agents.touhoudb_artist_context import ARTIST_LOOKUP_GUIDANCE

    settings.ingestion_feedback_repairs = repairs
    settings.ingestion_artist_lookup = lookup
    frozen_feedback = prompt_text("feedback")
    initial = (
        corrected_decision("arranger_names", ["Escarmew"])
        if repairs
        else Decision(action="review", reason="Creator field needs correction")
    )
    responses = [
        httpx.Response(200, json=completion(extraction(arranger_names=[]))),
        httpx.Response(200, json=completion(initial)),
    ]
    if repairs:
        responses.append(
            httpx.Response(
                200,
                json=completion(
                    Decision(
                        action="stub", reason="Recording credits support a manual stub proposal"
                    )
                ),
            )
        )
    route = respx_mock.post(OPENAI_URL).mock(side_effect=responses)
    result = await find(OpenAIExtractor(settings, tdb))
    requests = [json.loads(call.request.content) for call in route.calls]
    boundary_guidance = (
        files("lotad.agents")
        .joinpath("prompts", "recording_boundaries.txt")
        .read_text(encoding="utf-8")
    )
    # Both the correction-capable call and the final decision need the medley rule.
    assert all(boundary_guidance in request["input"][0]["content"] for request in requests)
    first, feedback = requests[:2]
    first_prompt = " ".join(first["input"][0]["content"].split())
    feedback_prompt = " ".join(feedback["input"][0]["content"].split())

    # Extraction can request comments in other flows, but never catalog/artist lookups.
    assert first["input"][0]["content"] == prompt_text("simplified")
    assert ARTIST_LOOKUP_GUIDANCE not in first["input"][0]["content"]
    assert "catalog entries and linked-page contents are unavailable here" in first_prompt
    assert "lookup_artist_identities" not in [t["name"] for t in first.get("tools", [])]
    assert "corrections" not in first["text"]["format"]["schema"]["properties"]

    # Initial feedback changes capabilities only when the corresponding feature is enabled.
    assert ("Your decision cannot edit extraction." in feedback_prompt) is (not repairs)
    assert ("corrections" in feedback["text"]["format"]["schema"]["properties"]) is repairs
    assert [t["name"] for t in feedback.get("tools", [])] == (
        ["lookup_artist_identities"] if lookup else []
    )
    assert (ARTIST_LOOKUP_GUIDANCE in feedback["input"][0]["content"]) is lookup
    if lookup:
        assert feedback["tool_choice"] == "auto"
    if repairs:
        assert "You may propose supported extraction corrections" in feedback_prompt
        assert "There is only one correction pass" in feedback_prompt
        final = requests[2]
        final_prompt = " ".join(final["input"][0]["content"].split())
        assert "Return a final decision without further corrections" in final_prompt
        assert "Your decision cannot edit extraction." in final_prompt
        assert "corrections" not in final["text"]["format"]["schema"]["properties"]
        assert not final.get("tools")
        assert ARTIST_LOOKUP_GUIDANCE not in final["input"][0]["content"]
        evidence = json.loads(final["input"][1]["content"])
        assert evidence["extraction"]["arranger_names"] == ["Escarmew"]
    assert len(requests) == (3 if repairs else 2)
    assert prompt_text("feedback") == frozen_feedback
    lines = []
    _render_ingest_failed_section(lines, _enrichment_data(result), None, {}, 1)
    expected_lookup = "offered, not requested" if lookup else "disabled"
    assert f"Artist lookup: {expected_lookup}" in "\n".join(lines)


async def test_publication_date_reaches_both_stages_and_prefills_manual_stub(
    settings, tdb, respx_mock
):
    from datetime import datetime

    from lotad.agents.publication_date import PUBLICATION_GUIDANCE

    route = responses(
        respx_mock,
        extraction(
            release_date="2019-12-10",
            extraction_notes="Inferred from creator upload publication date",
        ),
        Decision(action="stub", reason="Creator upload"),
    )
    result = await OpenAIExtractor(settings, tdb).find_match(
        title="New recording",
        description="My arrangement of Source theme",
        duration_seconds=301,
        channel_name="Creator",
        published_at=datetime.fromisoformat("2019-12-11T01:52:31+09:00"),
    )
    first, second = [json.loads(call.request.content) for call in route.calls]
    assert json.loads(first["input"][1]["content"])["published_date"] == "2019-12-10"
    assert json.loads(second["input"][1]["content"])["video"]["published_date"] == "2019-12-10"
    assert PUBLICATION_GUIDANCE in first["input"][0]["content"]
    assert PUBLICATION_GUIDANCE in second["input"][0]["content"]
    data = _enrichment_data(result)
    assert data["llm_classification"]["release_date"] == "2019-12-10"
    assert "Inferred" in data["llm_classification"]["extraction_notes"]
    assert not _can_auto_ingest(result)
    lines = []
    _render_ingest_failed_section(lines, data, None, {}, 1)
    assert "Release date: 2019-12-10" in "\n".join(lines)


async def test_catalog_date_can_correct_upload_date_before_final_decision(
    settings, tdb, respx_mock
):
    from datetime import UTC, datetime

    tdb.search_songs.return_value = [
        SongDetail(id=10, name="Recording", publishDate="2017-05-07T00:00:00")
    ]
    repair = corrected_decision("release_date", "2017-05-07")
    route = respx_mock.post(OPENAI_URL).mock(
        side_effect=[
            httpx.Response(200, json=completion(extraction(release_date="2019-12-11"))),
            httpx.Response(200, json=completion(repair)),
            httpx.Response(
                200, json=completion(Decision(action="review", reason="Earlier catalog release"))
            ),
        ]
    )
    result = await OpenAIExtractor(settings, tdb).find_match(
        title="Recording",
        description="Creator upload",
        duration_seconds=301,
        published_at=datetime(2019, 12, 11, tzinfo=UTC),
    )
    assert result.classification.release_date == "2017-05-07"
    for call in route.calls[1:]:
        evidence = json.loads(json.loads(call.request.content)["input"][1]["content"])
        assert evidence["video"]["published_date"] == "2019-12-11"
        assert evidence["catalog_release_dates"]["song:10"]["publish_date"] == "2017-05-07T00:00:00"
    assert result.llm_metadata["metadata_repair"]["retrieval_repeated"] is False


async def test_resolver_shows_publication_date_without_proposing_a_release_date(monkeypatch):
    from datetime import UTC, datetime
    from io import StringIO

    from rich.console import Console

    output = StringIO()
    monkeypatch.setattr(_wizards, "console", Console(file=output, width=120))

    def quit_after_preview(*args, **kwargs):
        assert "Video published: 2019-12-11 (UTC)" in output.getvalue()
        return "q"

    monkeypatch.setattr(_wizards.click, "prompt", quit_after_preview)
    extracted = extraction(release_date=None)
    await _wizards._resolve_ingest_failed(
        1,
        {
            "task": {"data": {"llm_classification": extracted.model_dump(mode="json")}},
            "video": {"title": "Recording", "published_at": datetime(2019, 12, 11, tzinfo=UTC)},
        },
    )
    assert "Release date" not in output.getvalue()


async def test_legacy_backend_receives_publication_date(settings, tdb):
    from datetime import UTC, datetime

    from lotad.agents.publication_date import PUBLICATION_GUIDANCE

    settings.anthropic_api_key = "test-key"
    create = AsyncMock(
        return_value=SimpleNamespace(
            content=[
                SimpleNamespace(
                    type="tool_use",
                    name="classify_video",
                    input=extraction(release_date="2019-12-11").model_dump(mode="json"),
                )
            ]
        )
    )
    extractor = ClaudeExtractor(settings, tdb)
    extractor._client = SimpleNamespace(messages=SimpleNamespace(create=create))
    result = await extractor.classify_video(
        title="Creator upload",
        description="My arrangement of Source theme",
        duration_seconds=301,
        published_at=datetime(2019, 12, 11, tzinfo=UTC),
    )
    assert result.release_date == "2019-12-11"
    assert "published_date: 2019-12-11 (UTC)" in create.call_args.kwargs["messages"][0]["content"]
    assert PUBLICATION_GUIDANCE in create.call_args.kwargs["system"]


@pytest.mark.parametrize("missing_sources", [False, True])
async def test_medley_recording_correction_preserves_or_repairs_source_themes(
    settings, tdb, respx_mock, missing_sources
):
    themes = ["幻視の夜 ～ Ghostly Eyes", "蠢々秋月 ～ Mooned Insect"]
    extracted = extraction(
        video_type="composite_tracks",
        song_title="Night medley",
        circle_name=None,
        arranger_names=["Creator"],
        original_song_names=[] if missing_sources else themes,
        tracks=[{"title": theme} for theme in themes] + [{"title": "Transition"}],
    )
    corrections = [
        {"field": "video_type", "value": "single_song", "evidence": "One continuous medley"},
        {
            "field": "tracks",
            "value": [],
            "evidence": "Timestamps mark themes/sections, not recordings",
        },
    ]
    if missing_sources:
        corrections.append(
            {
                "field": "original_song_names",
                "value": themes,
                "evidence": "Two source themes are credited; Transition is a section label",
            }
        )
    route = respx_mock.post(OPENAI_URL).mock(
        side_effect=[
            httpx.Response(200, json=completion(extracted)),
            httpx.Response(
                200,
                json=completion(
                    FeedbackDecision(
                        action="review",
                        reason="Correct recording boundaries",
                        corrections=corrections,
                    )
                ),
            ),
            httpx.Response(
                200, json=completion(Decision(action="stub", reason="Supported creator medley"))
            ),
        ]
    )
    result = await OpenAIExtractor(settings, tdb).find_match(
        title="Night medley",
        duration_seconds=420,
        channel_name="Creator",
        description=(
            "My continuous medley. Arranged by Creator. Source themes:\n"
            "00:00 幻視の夜 ～ Ghostly Eyes\n02:00 蠢々秋月 ～ Mooned Insect\n"
            "04:00 Transition (section label)"
        ),
    )
    assert result.video_type == VideoType.SINGLE_SONG
    assert result.classification.tracks == []
    assert result.classification.original_song_names == themes
    assert result.decision.action == "stub" and not _can_auto_ingest(result)
    assert _enrichment_data(result)["llm_classification"]["original_song_names"] == themes
    evidence = json.loads(json.loads(route.calls[-1].request.content)["input"][1]["content"])
    assert evidence["extraction"]["tracks"] == []
    assert evidence["extraction"]["original_song_names"] == themes
