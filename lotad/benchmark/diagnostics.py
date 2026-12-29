"""Observable output differences and safe, offline inspection of benchmark runs."""

from __future__ import annotations

import json
from importlib.resources import files
from pathlib import Path
from typing import Any

from lotad.benchmark.models import Case, Dataset


def field_category(field: str) -> str:
    if field == "video_type":
        return "classification"
    if field == "tracks":
        return "track_sequence"
    if field in {"arranger_names", "vocalist_names", "lyricist_names", "circle_name"}:
        return "artist_credits"
    if field.startswith("original_song_names"):
        return "source_themes"
    if field == "is_original_composition":
        return "originality"
    if field in {"song_title", "album_title"}:
        return "title_or_release"
    return "other_metadata"


def diagnose(case: Case, row: dict[str, Any]) -> dict[str, Any]:
    """Describe what differs, without claiming access to why a model reasoned that way."""
    grade = row["grade"]
    extracted = row.get("extraction") or {}
    categories: set[str] = set()
    differences = []
    if row["status"] != "ok":
        categories.add("call_or_validation_failure")
    if grade.get("graded"):
        for field, correct in grade["fields"].items():
            if correct:
                continue
            if field == "video_type":
                expected: Any = [case.labels.video_type]
            elif field == "original_song_names_no_section_labels":
                expected = {"must_not_include": case.labels.forbidden_original_song_names}
            else:
                expected = case.labels.fields[field]
            source_field = "original_song_names" if field.endswith("_no_section_labels") else field
            differences.append(
                {"field": field, "expected": expected, "observed": extracted.get(source_field)}
            )
            # A failed extraction has no observed metadata to diagnose as a model confusion.
            if row.get("extraction") is not None:
                categories.add(field_category(field))
        for flag, category in [
            ("version_mismatch", "recording_version"),
            ("false_accept", "wrong_match"),
            ("false_stub", "unsupported_stub"),
            ("unnecessary_review", "unnecessary_review"),
        ]:
            if grade.get(flag):
                categories.add(category)
        if (
            grade.get("stub_metadata_correct") is False
            and (row.get("decision") or {}).get("action") == "stub"
        ):
            categories.add("stub_metadata")
        if grade.get("severity_category") == "mistaken_exclusion":
            categories.add("mistaken_exclusion")
    return {"categories": sorted(categories), "field_differences": differences}


def public_call(call: dict[str, Any]) -> dict[str, Any]:
    """Only request inputs, usage and status. Never expose provider reasoning blocks."""
    request = call.get("request") or {}
    allowed = {
        "model",
        "system",
        "max_tokens",
        "max_output_tokens",
        "temperature",
        "thinking",
        "reasoning",
        "output_config",
        "text",
        "prompt_cache_key",
        "prompt_cache_options",
    }
    safe_request = {k: v for k, v in request.items() if k in allowed}
    for key in ["messages", "input"]:
        if isinstance(request.get(key), list):
            safe_request[key] = [
                m for m in request[key] if m.get("role") in {"user", "system", "developer"}
            ]
    return {
        "stage": call.get("stage"),
        "status": call.get("status"),
        "stop_reason": call.get("stop_reason"),
        "usage": call.get("usage"),
        "elapsed_seconds": call.get("elapsed_seconds"),
        "cost_usd": call.get("cost_usd"),
        "request": safe_request,
    }


def explorer(
    dataset: Dataset,
    rows: list[dict[str, Any]],
    calls: dict[str, Any],
    summary: dict[str, Any],
    manifest: dict[str, Any],
    output: Path,
) -> None:
    data = {
        "cases": {c.id: c.model_dump(mode="json") for c in dataset.cases},
        "rows": rows,
        "calls": {k: public_call(v) for k, v in calls.items()},
        "summary": summary,
        "provenance": {
            k: manifest.get(k)
            for k in [
                "evidence_hash",
                "prompts",
                "variants",
                "adapter",
                "matcher",
                "grader",
                "comparison_runs",
            ]
        },
    }
    encoded = json.dumps(data, ensure_ascii=False).replace("<", "\\u003c")
    encoded = (
        encoded.replace("&", "\\u0026").replace("\u2028", "\\u2028").replace("\u2029", "\\u2029")
    )
    template = (
        files("lotad.benchmark").joinpath("templates", "explorer.html").read_text(encoding="utf-8")
    )
    sorting = (
        files("lotad.benchmark").joinpath("templates", "sortable.js").read_text(encoding="utf-8")
    )
    output.write_text(
        template.replace("__TABLE_SORTING__", sorting).replace("__BENCHMARK_DATA__", encoded),
        encoding="utf-8",
    )
