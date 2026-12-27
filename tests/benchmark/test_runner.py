import httpx
import pytest

from lotad.benchmark.capture import from_rows
from lotad.benchmark.models import (
    variants,
)
from lotad.benchmark.providers import (
    ANTHROPIC_URL,
    Provider,
)
from lotad.benchmark.runner import BudgetExceeded, Experiment, evidence_hash
from lotad.benchmark.verification import BASE, collect

from .helpers import extraction, response


async def test_budget_prevents_request_and_timeout_is_not_reissued(
    tmp_path, case, matrix, respx_mock, monkeypatch
):
    monkeypatch.setenv("ANTHROPIC_API_KEY", "fake-key")
    route = respx_mock.post(ANTHROPIC_URL).mock(side_effect=httpx.ReadTimeout("timeout"))
    async with httpx.AsyncClient() as client:
        experiment = Experiment(tmp_path, 0.000001, Provider(client))
        with pytest.raises(BudgetExceeded):
            await experiment.stage(case, variants(matrix)[0], matrix, "extraction")
        assert route.call_count == 0
        experiment = Experiment(tmp_path, 1, Provider(client))
        first = await experiment.stage(case, variants(matrix)[0], matrix, "extraction")
        reserved = experiment.spent
        resumed = Experiment(tmp_path, 1, Provider(client))
        again = await resumed.stage(case, variants(matrix)[0], matrix, "extraction")
    assert first == again and first["billing_unknown"]
    assert route.call_count == 1 and resumed.spent == reserved > 0


def test_archived_titles_and_album_ids_keep_provenance():
    d = from_rows(
        [{"task_id": 1, "tags": [], "reason": "test"}],
        [
            {
                "id": 1,
                "related_video_id": 2,
                "status": "OPEN",
                "task_type": "INGEST_FAILED",
                "data": {
                    "title": "Archived",
                    "llm_match": {"video_type": "full_album", "best_match": {"touhoudb_id": 42}},
                },
            }
        ],
        [{"id": 2, "video_id": "abcdefghijk", "title": "Private video"}],
        "now",
    )
    assert d.cases[0].video.title == "Archived"
    assert d.cases[0].historical["candidate_seeds"] == ["album:42"]
    assert d.cases[0].historical["title_source"] == "task archive"
    assert not d.cases[0].candidates_frozen


async def test_rate_limited_retry_is_explicit_and_archived(
    tmp_path, case, matrix, respx_mock, monkeypatch
):
    monkeypatch.setenv("ANTHROPIC_API_KEY", "fake-key")
    route = respx_mock.post(ANTHROPIC_URL).mock(
        side_effect=[
            httpx.Response(429, json={"error": {"message": "Rate limited"}}),
            httpx.Response(200, json=response(extraction())),
        ]
    )
    async with httpx.AsyncClient() as client:
        v = variants(matrix)[0]
        e = Experiment(tmp_path, 1, Provider(client))
        await e.stage(case, v, matrix, "extraction")
        await e.stage(case, v, matrix, "extraction")
        assert route.call_count == 1
        retried = Experiment(tmp_path, 1, Provider(client), retry_rate_limited=True)
        assert (await retried.stage(case, v, matrix, "extraction"))["status"] == "ok"
    assert route.call_count == 2
    assert len(list((tmp_path / "rate-limited").glob("*.json"))) == 1


async def test_verification_is_get_only_resumable_and_separate_from_inputs(
    dataset, tmp_path, respx_mock
):
    before = evidence_hash(dataset)
    pv = respx_mock.get(BASE + "songs/byPv").respond(200, content=b"null")
    candidate = respx_mock.get(BASE + "songs/42").respond(200, json={"id": 42, "name": "Source"})
    search = respx_mock.get(BASE + "songs").respond(
        200, json={"items": [{"id": 99, "name": "Different version"}], "totalCount": 102}
    )
    absent = respx_mock.get(BASE + "albums/999").respond(404)
    queries = {"case": [{"query": "Source"}, {"entity": "albums", "id": 999}]}
    output = tmp_path / "audit.json"
    result = await collect(dataset, queries, output)
    assert len(result["cases"]["case"]) == 4
    assert {entry["status"] for entry in result["requests"].values()} == {200, 404}
    assert any(entry["truncated"] for entry in result["requests"].values())
    assert any(
        entry["status"] == 200 and not entry["items"] for entry in result["requests"].values()
    )
    await collect(dataset, queries, output)
    assert all(route.call_count == 1 for route in [pv, candidate, search, absent])
    assert evidence_hash(dataset) == before
    assert all(call.request.method == "GET" for call in respx_mock.calls)
    with pytest.raises(ValueError, match="public catalog GET"):
        await collect(dataset, {"case": [{"entity": "https://elsewhere", "query": "x"}]}, output)
