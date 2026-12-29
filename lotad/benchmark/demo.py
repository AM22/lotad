"""Fabricate an explicitly marked report preview, entirely offline."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from lotad.benchmark.matching import available_matches, expected_action
from lotad.benchmark.models import Dataset, Decision, Extraction
from lotad.benchmark.prompting import (
    extraction_input,
    feedback_input,
    feedback_prompt_text,
    prompt_text,
)
from lotad.benchmark.report import report
from lotad.benchmark.runner import evidence_hash, write_json


def make_demo(dataset: Dataset, output: Path) -> dict[str, Any]:
    if output.exists() and any(output.iterdir()):
        raise ValueError("Demo output must be a new or empty directory")
    run = output / "run"
    run.mkdir(parents=True, exist_ok=True)
    scenarios = {
        "DEMO A / legacy": {
            "task-5514": "classification",
            "task-3033": "translation",
            "task-9910": "illustrator",
            "task-5992": "version",
            "task-312": "tracks",
            "task-2157": "exclude",
            "task-73": "stub",
            "task-3702": "truncated",
        },
        "DEMO A / simplified": {
            "task-5992": "version",
            "task-73": "stub",
            "task-3185": "review",
        },
        "DEMO B / legacy": {
            "task-5514": "classification",
            "task-5992": "version",
            "task-9910": "illustrator",
        },
        "DEMO B / simplified": {"task-5992": "version", "task-3185": "review"},
    }
    write_json(run / "dataset.json", dataset.model_dump(mode="json"))
    write_json(
        run / "manifest.json",
        {
            "synthetic": True,
            "evidence_hash": evidence_hash(dataset),
            "variants": [{"name": name, "illustrative": True} for name in scenarios],
            "prompts": {"note": "Existing prompts shown for layout; no calls were made."},
        },
    )
    rows = []
    for index, (variant, failures) in enumerate(scenarios.items()):
        for case in dataset.cases:
            extracted = Extraction.model_validate(
                {
                    "video_type": case.labels.video_type or "unknown",
                    "confidence_in_classification": "HIGH",
                    **{k: alternatives[0] for k, alternatives in case.labels.fields.items()},
                }
            )
            action = expected_action(case) or "review"
            decision = Decision.model_validate(
                {
                    "action": action,
                    "matches": available_matches(case)[0] if action == "match" else [],
                    "reason": "Fabricated example: evidence supports this action.",
                }
            )
            mistake = failures.get(case.id)
            status = "ok"
            if mistake == "classification":
                extracted.video_type = "composite_tracks"
                extracted.tracks = []
                extracted.extraction_notes = (
                    "Fabricated error: two source themes were treated as separate recordings."
                )
                decision = Decision(
                    action="review", reason="Fabricated: component tracks need matches."
                )
            elif mistake == "translation":
                extracted.song_title = "반딧불이 잡기 놀이"
                extracted.extraction_notes = "Fabricated error: used the uploader translation."
            elif mistake == "illustrator":
                extracted.arranger_names = ["baba seimajo"]
                extracted.extraction_notes = "Fabricated error: interpreted Artist as arranger."
            elif mistake == "version":
                decision = Decision(
                    action="match",
                    matches=["song:159147"],
                    reason="Fabricated error: accepted the older version despite the remaster tag.",
                )
            elif mistake == "tracks":
                extracted.tracks.reverse()
                decision = Decision(
                    action="review", reason="Fabricated: recording order uncertain."
                )
            elif mistake == "exclude":
                extracted.video_type = "preview"
                decision = Decision(action="exclude", reason="Fabricated error: assumed an XFD.")
            elif mistake == "stub":
                extracted.arranger_names = ["Uncredited uploader"]
                decision = Decision(
                    action="stub", reason="Fabricated error: assumed uploader authorship."
                )
            elif mistake == "review":
                decision = Decision(
                    action="review", reason="Fabricated regression: deferred a usable stub."
                )
            elif mistake == "truncated":
                status = "truncated"
            calls: list[dict[str, Any]] = []
            prompt = "simplified" if "simplified" in variant else "legacy_corrected"
            for stage in ["extraction", "feedback"]:
                if stage == "feedback" and status == "truncated":
                    continue
                key = f"demo-{index}-{case.id}-{stage}"
                stage_status = status if stage == "extraction" else "ok"
                tokens = 4096 if stage_status == "truncated" else 330 + index * 31
                cost = (0.0008 + index * 0.00025) * (1.5 if stage == "feedback" else 1)
                call: dict[str, Any] = {
                    "key": key,
                    "synthetic": True,
                    "stage": stage,
                    "status": stage_status,
                    "stop_reason": "max_tokens" if stage_status == "truncated" else "end_turn",
                    "usage": {
                        "input_tokens": 1400,
                        "output_tokens": tokens,
                        "cache_read_tokens": 700,
                    },
                    "cost_usd": cost,
                    "charged_or_reserved_usd": cost,
                    "elapsed_seconds": 0.8 + index * 0.15,
                    "request": {
                        "model": variant,
                        "max_tokens": 4096,
                        "thinking": {"type": "disabled"},
                        "system": (
                            feedback_prompt_text(prompt)
                            if stage == "feedback"
                            else prompt_text(prompt)
                        ),
                        "messages": [
                            {
                                "role": "user",
                                "content": (
                                    feedback_input(case, extracted)
                                    if stage == "feedback"
                                    else extraction_input(case)
                                ),
                            }
                        ],
                    },
                }
                write_json(run / "calls" / f"{key}.json", call)
                calls.append(call)
            rows.append(
                {
                    "synthetic": True,
                    "case_id": case.id,
                    "variant": variant,
                    "tags": case.tags,
                    "status": status,
                    "extraction": extracted.model_dump() if status == "ok" else None,
                    "decision": decision.model_dump() if status == "ok" else None,
                    "call_keys": [c["key"] for c in calls],
                    "cost_usd": sum(c["cost_usd"] for c in calls),
                    "elapsed_seconds": sum(c["elapsed_seconds"] for c in calls),
                }
            )
    write_json(run / "results.json", rows)
    return report(run, output / "report")
