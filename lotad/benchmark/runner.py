"""Resumable experiments with per-call journals, conservative budgets and shared extraction."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx

from lotad.benchmark.matching import (
    GRADER_VERSION,
    MATCHER_VERSION,
    grade,
    rules_decision,
    validate_decision,
)
from lotad.benchmark.models import Case, Dataset, Decision, Extraction, Matrix, Variant, digest
from lotad.benchmark.prompting import (
    extraction_input,
    feedback_input,
    feedback_prompt_text,
    prompt_text,
)
from lotad.benchmark.providers import (
    ADAPTER_VERSION,
    Provider,
    build_request,
    conservative_cost_bound,
)


def evidence_hash(dataset: Dataset) -> str:
    return digest(
        [
            {
                "id": c.id,
                "video": c.video.model_dump(),
                "candidates": [a.model_dump() for a in c.candidates],
                "candidates_frozen": c.candidates_frozen,
            }
            for c in dataset.cases
        ]
    )


def write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")
    temp.replace(path)


def plan(dataset: Dataset, matrix: Matrix, selected: list[Variant]) -> dict[str, Any]:
    stages = {(v.model.name, v.effort, v.prompt) for v in selected}
    feedbacks = {(v.model.name, v.effort, v.prompt) for v in selected if v.feedback}
    return {
        "cases": len(dataset.cases),
        "variants": len(selected),
        "case_results": len(dataset.cases) * len(selected),
        "extraction_calls": len(stages) * len(dataset.cases),
        "feedback_calls_max": len(feedbacks) * len(dataset.cases),
        "max_output_tokens_per_call": matrix.max_output_tokens,
        "reviewed_cases": sum(c.labels.status == "reviewed" for c in dataset.cases),
        "frozen_candidate_pools": sum(c.candidates_frozen for c in dataset.cases),
        "variant_ids": [v.id for v in selected],
        "notes": [
            "Extraction is shared between rules/feedback arms; feedback adds one fresh request.",
            "Both arms receive the same frozen candidates; retrieval recall is separate.",
            "Provisional labels are never counted as accuracy evidence.",
            "Observed usage, including cache writes and hits, determines billed cost.",
        ],
    }


class BudgetExceeded(Exception):
    pass


class Experiment:
    def __init__(
        self,
        directory: Path,
        budget_usd: float,
        provider: Provider,
        retry_rate_limited: bool = False,
    ) -> None:
        self.directory = directory
        self.budget = budget_usd
        self.provider = provider
        self.retry_rate_limited = retry_rate_limited
        self.spent = 0.0
        for path in directory.glob("calls/*.json"):
            entry = json.loads(path.read_text())
            # In-flight/transport failures may have been billed; reserve their full bound.
            self.spent += entry.get("charged_or_reserved_usd", entry.get("reserved_usd", 0))

    async def stage(
        self,
        case: Case,
        variant: Variant,
        matrix: Matrix,
        name: str,
        extraction: Extraction | None = None,
    ) -> dict[str, Any]:
        output = Extraction if name == "extraction" else Decision
        system = (
            prompt_text(variant.prompt)
            if name == "extraction"
            else feedback_prompt_text(variant.prompt)
        )
        user = extraction_input(case) if extraction is None else feedback_input(case, extraction)
        payload = build_request(
            variant.model,
            variant.effort,
            system,
            user,
            output,
            matrix.max_output_tokens,
            matrix.cache,
        )
        key = digest(
            {"adapter": ADAPTER_VERSION, "provider": variant.model.provider, "payload": payload}
        )
        path = self.directory / "calls" / (key + ".json")
        if path.exists():
            previous = json.loads(path.read_text())
            if not (self.retry_rate_limited and previous.get("http_status") == 429):
                return previous
            # Explicitly retry only rejected 429s; preserve the original journal.
            archive = self.directory / "rate-limited"
            archive.mkdir(exist_ok=True)
            path.rename(
                archive / (key + "-" + datetime.now(UTC).strftime("%Y%m%d%H%M%S%f") + ".json")
            )
        reserve = conservative_cost_bound(payload, variant.model, matrix.max_output_tokens)
        if self.spent + reserve > self.budget:
            raise BudgetExceeded(
                f"Next request could exceed ${self.budget:.2f}; charged/reserved ${self.spent:.4f}"
            )
        entry = {
            "key": key,
            "case_id": case.id,
            "stage": name,
            "request": payload,
            "provider": variant.model.provider,
            "status": "in_flight",
            "reserved_usd": reserve,
            "started_at": datetime.now(UTC).isoformat(),
        }
        write_json(path, entry)  # crash-safe: never silently reissue an uncertain paid call
        self.spent += reserve
        result = await self.provider.call(variant.model, payload, output)
        charge = reserve if result.get("billing_unknown") else result.get("cost_usd", 0)
        self.spent += charge - reserve
        entry.update(result, charged_or_reserved_usd=charge)
        write_json(path, entry)
        return entry


async def run(
    dataset: Dataset,
    matrix: Matrix,
    selected: list[Variant],
    directory: Path,
    budget_usd: float,
    retry_rate_limited: bool = False,
) -> dict[str, Any]:
    if not selected or not dataset.cases:
        raise ValueError("Select at least one model configuration and case")
    if any(not c.candidates_frozen for c in dataset.cases):
        raise ValueError("Freeze candidate pools first (including intentional empty pools)")
    for variant in selected:
        Provider.check_key(variant.model)
    directory.mkdir(parents=True, exist_ok=True)
    lock = directory / ".running"
    try:
        handle = lock.open("x")
    except FileExistsError as exc:
        raise ValueError(
            "Run directory is locked; inspect any interrupted call before removing .running"
        ) from exc
    try:
        handle.write(datetime.now(UTC).isoformat())
        handle.close()
        manifest = {
            "evidence_hash": evidence_hash(dataset),
            "matrix": matrix.model_dump(),
            "implementation": digest(
                {
                    p.relative_to(Path(__file__).parents[1]).as_posix(): p.read_text(
                        encoding="utf-8"
                    )
                    for p in [
                        *Path(__file__).parent.glob("*.py"),
                        *Path(__file__).parents[1].joinpath("agents").glob("shared_*.py"),
                        Path(__file__).parents[1] / "agents" / "openai_api.py",
                    ]
                }
            ),
            "adapter": ADAPTER_VERSION,
            "matcher": MATCHER_VERSION,
            "grader": GRADER_VERSION,
            "prompts": {
                **{p: digest(prompt_text(p)) for p in [*matrix.prompts, "feedback"]},
                **{f"feedback/{p}": digest(feedback_prompt_text(p)) for p in matrix.prompts},
            },
            "variants": [v.model_dump() for v in selected],
        }
        manifest_path = directory / "manifest.json"
        if manifest_path.exists() and json.loads(manifest_path.read_text()) != manifest:
            raise ValueError("Run manifest changed; use a new output directory for this experiment")
        write_json(manifest_path, manifest)
        write_json(directory / "dataset.json", dataset.model_dump(mode="json"))
        stopped = None
        results: list[dict[str, Any]] = []
        async with httpx.AsyncClient(timeout=120) as client:
            experiment = Experiment(directory, budget_usd, Provider(client), retry_rate_limited)
            # Keep shared prefixes adjacent; no artificial padding or unbilled warmups.
            for variant in selected:
                for case in dataset.cases:
                    try:
                        extracted = await experiment.stage(case, variant, matrix, "extraction")
                        parsed = (
                            Extraction.model_validate(extracted["value"])
                            if extracted["status"] == "ok"
                            else None
                        )
                        decision = None
                        feedback = None
                        status = extracted["status"]
                        if parsed is not None:
                            if variant.feedback:
                                feedback = await experiment.stage(
                                    case, variant, matrix, "feedback", parsed
                                )
                                status = feedback["status"]
                                if status == "ok":
                                    decision = Decision.model_validate(feedback["value"])
                            else:
                                decision = rules_decision(case, parsed)
                            if decision is not None:
                                try:
                                    validate_decision(case, parsed, decision)
                                except ValueError:
                                    status = "invalid_decision"
                        calls = [extracted] + ([feedback] if feedback else [])
                        row = {
                            "case_id": case.id,
                            "variant": variant.id,
                            "tags": case.tags,
                            "status": status,
                            "extraction": parsed.model_dump() if parsed else None,
                            "decision": decision.model_dump() if decision else None,
                            "grade": grade(case, parsed, decision),
                            "call_keys": [c["key"] for c in calls],
                            "cost_usd": sum(c.get("cost_usd", 0) for c in calls),
                            "elapsed_seconds": sum(c.get("elapsed_seconds", 0) for c in calls),
                        }
                        results.append(row)
                        write_json(directory / "results.json", results)
                        print(
                            f"{variant.id} {case.id}: {status}; "
                            f"spent/reserved ${experiment.spent:.4f}",
                            flush=True,
                        )
                        if any(
                            c.get("billing_unknown") or c["status"] == "in_flight" for c in calls
                        ):
                            stopped = "Uncertain billed request; inspect journal before proceeding"
                            break
                        if any(c.get("http_status") in {400, 401, 403, 404, 429} for c in calls):
                            stopped = "Provider rejected request or rate limited; inspect journal"
                            break
                    except BudgetExceeded as exc:
                        stopped = str(exc)
                        break
                if stopped:
                    break
            summary = {
                "completed_results": len(results),
                "planned_results": len(selected) * len(dataset.cases),
                "unique_calls": len(list((directory / "calls").glob("*.json"))),
                "charged_or_reserved_usd": experiment.spent,
                "stopped": stopped,
            }
            write_json(directory / "run-summary.json", summary)
            return summary
    finally:
        lock.unlink(missing_ok=True)
