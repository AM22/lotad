import json
import sys
from pathlib import Path

import httpx
import pytest

from lotad.benchmark.demo import make_demo
from lotad.benchmark.diagnostics import diagnose, public_call
from lotad.benchmark.matching import grade
from lotad.benchmark.models import (
    Decision,
    Labels,
    read_dataset,
    variants,
)
from lotad.benchmark.providers import (
    ANTHROPIC_URL,
)
from lotad.benchmark.report import cache_summary, report, review, summarize
from lotad.benchmark.runner import evidence_hash, run, write_json

from .helpers import extraction, response, reviewed_labels, usable_extraction


def test_cache_metrics_separate_stages_and_unknown_usage():
    calls = {
        "extract": {
            "stage": "extraction",
            "status": "ok",
            "usage": {"input_tokens": 200, "cache_read_tokens": 700, "cache_write_tokens": 100},
        },
        "decide": {"stage": "feedback", "status": "ok", "usage": {"input_tokens": 100}},
    }
    row = {
        "variant": "v",
        "grade": {"graded": False},
        "call_keys": ["extract", "decide"],
        "status": "ok",
        "cost_usd": 0.1,
        "elapsed_seconds": 1,
    }
    result = summarize([row], calls)[0]
    assert result["cache_read_fraction"] == 700 / 1100
    stages = result["cache_by_stage"]
    assert stages["extraction"]["cache_read_fraction"] == 0.7
    assert stages["extraction"]["cache_write_tokens"] == 100
    assert stages["extraction"]["calls_with_cache_reads"] == 1
    assert stages["feedback"]["cache_read_fraction"] == 0
    assert stages["feedback"]["calls_with_cache_reads"] == 0
    unknown = cache_summary([{"status": "error"}])
    assert unknown["calls"] == 1 and unknown["calls_with_usage"] == 0
    assert unknown["cache_read_fraction"] is None


async def test_shared_extraction_resume_reports_and_manifest(
    tmp_path, dataset, matrix, respx_mock, monkeypatch
):
    monkeypatch.setenv("ANTHROPIC_API_KEY", "fake-key")
    route = respx_mock.post(ANTHROPIC_URL).mock(
        side_effect=[
            httpx.Response(200, json=response(extraction())),
            httpx.Response(
                200, json=response(Decision(action="match", matches=["song:42"], reason="match"))
            ),
        ]
    )
    out = tmp_path / "run"
    result = await run(dataset, matrix, variants(matrix), out, 1)
    assert result["unique_calls"] == 2 and result["completed_results"] == 2
    await run(dataset, matrix, variants(matrix), out, 1)
    assert route.call_count == 2
    monkeypatch.setattr("lotad.benchmark.report.figures", lambda *args: [])
    summary = report(out, tmp_path / "report")
    assert all(v["match_accuracy"] is None for v in summary["variants"])
    assert all(v["mean_severity_penalty"] is None for v in summary["variants"])
    dataset.cases[0].labels = Labels(
        status="reviewed",
        outcome="match",
        catalog_status="present",
        reviewer="test",
        evidence=["checked"],
        acceptable_matches=[["song:42"]],
    )
    regraded = report(out, tmp_path / "regraded", dataset)
    assert all(v["match_accuracy"] == 1 for v in regraded["variants"])
    assert regraded["label_hash"] != summary["label_hash"]
    assert regraded["evidence_hash"] == summary["evidence_hash"]
    assert route.call_count == 2
    dataset.cases[0].video.title = "changed source"
    with pytest.raises(ValueError, match="source evidence"):
        report(out, tmp_path / "changed", dataset)
    with pytest.raises(ValueError, match="manifest changed"):
        await run(dataset, matrix, variants(matrix), out, 1)


def test_review_escapes_source_html(dataset, tmp_path):
    dataset.cases[0].video.description = '<script>alert("x")</script>'
    path = tmp_path / "review.html"
    review(dataset, path)
    assert '<script>alert("x")</script>' not in path.read_text()
    assert "&lt;script&gt;" in path.read_text()


def test_exportable_figures(tmp_path):
    pytest.importorskip("matplotlib")
    from lotad.benchmark.report import figures

    summary = [
        {
            "variant": "Synthetic test fixture",
            "mean_cost_usd": 0.001,
            "mean_output_tokens": 200,
            "mean_seconds": 1.5,
            "outcome_accuracy": 0.75,
            "mean_severity_penalty": 1.25,
        }
    ]
    names = figures(summary, tmp_path)
    assert len(names) == 5
    assert {"cost-quality.svg", "cost-severity.svg"} <= set(names)
    for name in names:
        assert (tmp_path / name).stat().st_size > 100
        assert (tmp_path / name.replace(".svg", ".png")).stat().st_size > 100


def test_reporting_counts_false_matches_on_all_outcomes(case):
    rows = []
    for outcome in ["match", "stub", "review", "exclude"]:
        case.labels = reviewed_labels(outcome)
        rows.append(
            {
                "variant": "test",
                "grade": grade(
                    case,
                    usable_extraction(),
                    Decision(action="match", matches=["song:42"], reason="overconfident"),
                ),
                "call_keys": [],
                "cost_usd": 0,
                "elapsed_seconds": 0,
                "status": "ok",
            }
        )
    summary = summarize(rows, {})[0]
    assert summary["match_accuracy"] == 1
    assert summary["match_annotated"] == 1
    assert summary["accepted_annotated"] == 4
    assert summary["false_accepts"] == 3
    assert summary["accept_precision"] == summary["outcome_accuracy"] == 0.25
    assert summary["correct_autoaccept_rate"] == 0.25
    assert {v["cases"] for v in summary["outcome_breakdown"].values()} == {1}
    assert summary["total_severity_penalty"] == 30
    assert summary["mean_severity_penalty"] == 7.5
    assert summary["severity_counts"]["false_match"] == 3
    assert sum(summary["severity_counts"].values()) == summary["reviewed"]


def test_severity_prefers_safe_deferral_without_changing_strict_accuracy(case):
    case.labels = reviewed_labels("match")
    extracted = usable_extraction()
    good = grade(case, extracted, Decision(action="match", matches=["song:42"], reason="correct"))
    risky = grade(case, extracted, Decision(action="match", matches=["song:99"], reason="wrong"))
    cautious = grade(case, extracted, Decision(action="review", reason="uncertain"))
    groups = {
        "risky": [good] * 42 + [risky],
        "cautious": [good] * 38 + [cautious] * 5,
    }
    rows = [
        {
            "variant": name,
            "grade": graded,
            "call_keys": [],
            "cost_usd": 0,
            "elapsed_seconds": 0,
            "status": "ok",
        }
        for name, grades in groups.items()
        for graded in grades
    ]
    results = {s["variant"]: s for s in summarize(rows, {})}
    assert results["risky"]["outcome_accuracy"] == 42 / 43
    assert results["cautious"]["outcome_accuracy"] == 38 / 43
    assert results["risky"]["mean_severity_penalty"] == 10 / 43
    assert results["cautious"]["mean_severity_penalty"] == 5 / 43


def test_severity_regrading_cli_is_offline_and_records_weights(
    tmp_path, dataset, monkeypatch, respx_mock
):
    from lotad.benchmark.__main__ import main

    dataset.cases[0].labels = reviewed_labels("match")
    out = tmp_path / "run"
    write_json(out / "dataset.json", dataset.model_dump())
    write_json(out / "manifest.json", {"evidence_hash": evidence_hash(dataset), "variants": ["v"]})
    rows = []
    for predicted in ["stub", "exclude", None]:
        rows.append(
            {
                "variant": predicted or "failure",
                "case_id": "case",
                "extraction": usable_extraction().model_dump() if predicted else None,
                "decision": Decision(action=predicted, reason="test").model_dump()
                if predicted
                else None,
                "call_keys": [],
                "cost_usd": 0,
                "elapsed_seconds": 0,
                "status": "ok" if predicted else "truncated",
            }
        )
    write_json(out / "results.json", rows)
    before = {p.name: p.read_bytes() for p in out.iterdir()}
    monkeypatch.setattr("lotad.benchmark.report.figures", lambda *args: [])
    defaults = report(out, tmp_path / "defaults")
    default_values = {v["variant"]: v for v in defaults["variants"]}
    assert default_values["stub"]["mean_severity_penalty"] == 2
    assert default_values["exclude"]["mean_severity_penalty"] == 5
    weight_file = tmp_path / "weights.json"
    write_json(weight_file, {"false_stub": 7, "mistaken_exclusion": 3, "failure": 2})
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "benchmark",
            "report",
            "--run-dir",
            str(out),
            "--out",
            str(tmp_path / "custom"),
            "--weights",
            str(weight_file),
        ],
    )
    main()
    custom = json.loads((tmp_path / "custom" / "summary.json").read_text())
    values = {v["variant"]: v for v in custom["variants"]}
    assert values["stub"]["mean_severity_penalty"] == 7
    assert values["exclude"]["mean_severity_penalty"] == 3
    assert values["failure"]["mean_severity_penalty"] == 2
    assert all(v["outcome_accuracy"] == 0 for v in custom["variants"])
    assert all(v["outcome_accuracy"] == 0 for v in defaults["variants"])
    assert custom["severity_weights"]["false_match"] == 10
    assert custom["severity_weights_hash"] != defaults["severity_weights_hash"]
    assert custom["label_hash"] == defaults["label_hash"]
    assert custom["evidence_hash"] == defaults["evidence_hash"]
    assert before == {p.name: p.read_bytes() for p in out.iterdir()}
    assert not respx_mock.calls
    assert "mean_severity_penalty" in (tmp_path / "custom" / "summary.csv").read_text()
    assert "severity_weights" in (tmp_path / "custom" / "summary.csv").read_text()
    assert "lower is better" in (tmp_path / "custom" / "index.html").read_text()


def test_diagnostics_explain_fields_even_when_outcome_is_correct(case):
    case.labels = reviewed_labels("match")
    extracted = usable_extraction().model_copy(update={"arranger_names": ["Illustrator"]})
    decision = Decision(action="match", matches=["song:42"], reason="Recording identity matches")
    row = {
        "status": "ok",
        "extraction": extracted.model_dump(),
        "decision": decision.model_dump(),
        "grade": grade(case, extracted, decision),
    }
    assert row["grade"]["outcome_correct"] and row["grade"]["severity_penalty"] == 0
    details = diagnose(case, row)
    assert details["categories"] == ["artist_credits"]
    assert details["field_differences"] == [
        {
            "field": "arranger_names",
            "expected": [["Artist A", "Artist B"]],
            "observed": ["Illustrator"],
        }
    ]
    extracted.video_type = "composite_tracks"
    row.update(extraction=extracted.model_dump(), grade=grade(case, extracted, decision))
    assert "classification" in diagnose(case, row)["categories"]
    row.update(status="truncated", extraction=None, decision=None, grade=grade(case, None, None))
    assert diagnose(case, row)["categories"] == ["call_or_validation_failure"]


def test_explorer_exports_public_requests_not_provider_reasoning():
    call = {
        "stage": "extraction",
        "status": "ok",
        "stop_reason": "end_turn",
        "request": {
            "model": "test",
            "system": "Public instructions",
            "messages": [{"role": "user", "content": "Source metadata"}],
            "headers": {"Authorization": "SECRET_KEY"},
        },
        "raw_response": {"thinking": "SECRET_INTERNAL_CONTENT"},
    }
    exported = json.dumps(public_call(call))
    assert "Source metadata" in exported and "Public instructions" in exported
    assert "SECRET" not in exported and "raw_response" not in exported


def test_saved_run_comparison_preserves_cost_and_rejects_changed_evidence(
    dataset, tmp_path, monkeypatch
):
    monkeypatch.setattr("lotad.benchmark.report.figures", lambda *args: [])
    dataset.cases[0].labels = reviewed_labels("match")
    dataset.cases[0].video.title = '</script><script>alert("unsafe")</script>'
    for name, action in [("before", "review"), ("after", "match")]:
        directory = tmp_path / name
        write_json(directory / "dataset.json", dataset.model_dump())
        write_json(
            directory / "manifest.json",
            {
                "evidence_hash": evidence_hash(dataset),
                "variants": [{"name": "same model"}],
            },
        )
        write_json(
            directory / "calls/shared-key.json",
            {
                "status": "ok",
                "cost_usd": 0.1,
                "charged_or_reserved_usd": 0.1,
                "raw_response": {"thinking": "SECRET_INTERNAL_CONTENT"},
            },
        )
        decision = Decision(
            action=action, matches=["song:42"] if action == "match" else [], reason="test"
        )
        write_json(
            directory / "results.json",
            [
                {
                    "case_id": "case",
                    "variant": "same variant",
                    "status": "ok",
                    "extraction": usable_extraction().model_dump(),
                    "decision": decision.model_dump(),
                    "call_keys": ["shared-key"],
                    "cost_usd": 0.1,
                    "elapsed_seconds": 1,
                }
            ],
        )
    output = tmp_path / "comparison"
    result = report(tmp_path / "before", output, compare_directories=[tmp_path / "after"])
    assert result["physical_calls"] == 2
    assert result["physical_charged_or_reserved_usd"] == 0.2
    assert {s["variant"] for s in result["variants"]} == {
        "1:before / same variant",
        "2:after / same variant",
    }
    assert {s["outcome_accuracy"] for s in result["variants"]} == {0, 1}
    html = (output / "explorer.html").read_text()
    assert 'alert("unsafe")</script>' not in html
    assert "SECRET_INTERNAL_CONTENT" not in html
    assert "\\u003c/script>" in html
    dataset.cases[0].video.comments = ["New evidence"]
    with pytest.raises(ValueError, match="source evidence"):
        report(tmp_path / "before", output, dataset, compare_directories=[tmp_path / "after"])
    with pytest.raises(ValueError, match="itself"):
        report(tmp_path / "before", output, compare_directories=[tmp_path / "before"])
    manifest = json.loads((tmp_path / "after/manifest.json").read_text())
    write_json(tmp_path / "after/manifest.json", {**manifest, "synthetic": True})
    with pytest.raises(ValueError, match="Synthetic previews"):
        report(tmp_path / "before", output, compare_directories=[tmp_path / "after"])


def test_demo_is_explicitly_synthetic_and_refuses_overwrite(tmp_path, monkeypatch):
    monkeypatch.setattr("lotad.benchmark.report.figures", lambda *args: [])
    dataset = read_dataset(Path(__file__).parents[2] / "benchmarks/ingestion/cases.json")
    result = make_demo(dataset, tmp_path / "preview")
    assert result["synthetic"] and len(result["variants"]) == 4
    assert all(s["cases"] == len(dataset.cases) for s in result["variants"])
    page = (tmp_path / "preview/report/explorer.html").read_text()
    assert "ILLUSTRATIVE DATA" in page and '"synthetic": true' in page
    data = json.loads((tmp_path / "preview/report/graded-results.json").read_text())
    bad = next(r for r in data if r["case_id"] == "task-5514" and r["variant"] == "DEMO A / legacy")
    good = next(
        r for r in data if r["case_id"] == "task-5514" and r["variant"] == "DEMO A / simplified"
    )
    assert "classification" in bad["diagnostics"]["categories"]
    assert "classification" not in good["diagnostics"]["categories"]
    with pytest.raises(ValueError, match="new or empty"):
        make_demo(dataset, tmp_path / "preview")
