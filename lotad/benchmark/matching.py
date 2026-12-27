"""Fixed-pool matching isolates extraction/reranking from changing API retrieval."""

from __future__ import annotations

import difflib
import unicodedata
from typing import Any

from lotad.benchmark.models import (
    Candidate,
    Case,
    Decision,
    Extraction,
    SeverityWeights,
    candidate_key,
)

MATCHER_VERSION = "fixed-pool-v2"
GRADER_VERSION = "outcomes-v5"


def stub_ready(extraction: Extraction | None) -> bool:
    """Minimum proposal payload; catalog absence is separately verified in gold labels."""
    return bool(
        extraction
        and extraction.video_type == "single_song"
        and extraction.song_title
        and extraction.song_title.strip()
        and (extraction.arranger_names or extraction.circle_name)
        and (extraction.original_song_names or extraction.is_original_composition is True)
    )


def available_matches(case: Case) -> list[list[str]]:
    pool = {candidate_key(c) for c in case.candidates}
    return [ids for ids in case.labels.acceptable_matches or [] if ids and set(ids) <= pool]


def expected_action(case: Case) -> str | None:
    if case.labels.outcome == "match" and not available_matches(case):
        return "review"
    return case.labels.outcome


def normalized(value: Any) -> Any:
    if isinstance(value, str):
        return " ".join(unicodedata.normalize("NFKC", value).casefold().split())
    if isinstance(value, list):
        return sorted((normalized(v) for v in value), key=str)
    if isinstance(value, dict):
        return {key: normalized(v) for key, v in value.items()}
    return value


def similarity(query: str, names: list[str]) -> float:
    return max(
        (difflib.SequenceMatcher(None, normalized(query), normalized(n)).ratio() for n in names),
        default=0.0,
    )


def candidate_score(extraction: Extraction, candidate: Candidate, duration: int | None) -> float:
    title = extraction.album_title if candidate.entity_type == "album" else extraction.song_title
    scores: list[tuple[float, float]] = []
    if title:
        scores.append((0.35, similarity(title, [candidate.name, *candidate.aliases])))
    if extraction.circle_name:
        scores.append(
            (
                0.25,
                similarity(
                    extraction.circle_name, candidate.artist_names + candidate.artist_aliases
                ),
            )
        )
    if extraction.album_title and candidate.entity_type == "song":
        scores.append((0.2, similarity(extraction.album_title, candidate.album_names)))
    if duration and candidate.duration_seconds:
        diff = abs(duration - candidate.duration_seconds) / candidate.duration_seconds
        scores.append((0.2, 1.0 if diff <= 0.1 else 0.5 if diff <= 0.2 else 0.0))
    return sum(w * s for w, s in scores) / sum(w for w, _ in scores) if scores else 0.0


def rules_decision(case: Case, extraction: Extraction) -> Decision:
    if extraction.video_type == "preview":
        return Decision(action="exclude", reason="Preview is not a complete recording")
    if extraction.video_type == "unknown":
        return Decision(action="review", reason="Unknown recording")
    if extraction.video_type == "composite_tracks":
        if not extraction.tracks:
            return Decision(action="review", reason="No identified component tracks")
        matches = []
        for track in extraction.tracks:
            component = extraction.model_copy(
                update={
                    "video_type": "single_song",
                    "song_title": track.title,
                    "circle_name": track.circle_name or extraction.circle_name,
                    "album_title": None,
                    "tracks": [],
                }
            )
            # Whole-video duration must not penalize individual tracks.
            component_case = case.model_copy(
                update={"video": case.video.model_copy(update={"duration_seconds": None})}
            )
            decision = rules_decision(component_case, component)
            if decision.action != "match":
                return Decision(action="review", reason="At least one component needs review")
            matches.extend(decision.matches)
        if len(matches) != len(set(matches)):
            return Decision(action="review", reason="Ambiguous repeated candidate")
        return Decision(action="match", matches=matches, reason="All components pass fixed rules")
    entity = "album" if extraction.video_type == "full_album" else "song"
    ranked = sorted(
        (
            (candidate_score(extraction, c, case.video.duration_seconds), c)
            for c in case.candidates
            if c.entity_type == entity
        ),
        key=lambda pair: (-pair[0], pair[1].id),
    )
    if not ranked:
        return Decision(
            action="review", reason="Empty candidate pool does not prove catalog absence"
        )
    score, best = ranked[0]
    margin = score - ranked[1][0] if len(ranked) > 1 else score
    if score >= 0.8 and margin >= 0.08:
        return Decision(
            action="match",
            matches=[candidate_key(best)],
            reason=f"Fixed-pool score={score:.3f}; margin={margin:.3f}",
        )
    return Decision(action="review", reason=f"Fixed-pool score={score:.3f}; margin={margin:.3f}")


def validate_decision(case: Case, extraction: Extraction, decision: Decision) -> None:
    allowed = {candidate_key(c) for c in case.candidates}
    if not set(decision.matches) <= allowed:
        raise ValueError("Feedback selected an ID outside the frozen candidate pool")
    if decision.action == "match" and extraction.video_type in {"preview", "unknown"}:
        raise ValueError("Preview/unknown cannot be automatically ingested")
    if decision.action == "stub" and not stub_ready(extraction):
        raise ValueError("Stub proposal needs a single title, creator and source/original evidence")
    if decision.action != "match":
        return
    if extraction.video_type in {"single_song", "full_album"}:
        entity = "album" if extraction.video_type == "full_album" else "song"
        if len(decision.matches) != 1 or not decision.matches[0].startswith(entity + ":"):
            raise ValueError(f"Expected exactly one {entity} candidate")
    if extraction.video_type == "composite_tracks" and (
        not extraction.tracks
        or len(decision.matches) != len(extraction.tracks)
        or any(not key.startswith("song:") for key in decision.matches)
    ):
        raise ValueError("Composite requires a song candidate for every identified recording")


def field_matches(field: str, actual: Any, expected: Any) -> bool:
    if field == "tracks":
        # Track order/count matter. Only explicitly annotated properties are graded,
        # so inherited circle credits need not be repeated (or required to be null).
        return (
            isinstance(actual, list)
            and isinstance(expected, list)
            and len(actual) == len(expected)
            and all(
                isinstance(found, dict)
                and isinstance(wanted, dict)
                and all(
                    key in found and normalized(found[key]) == normalized(value)
                    for key, value in wanted.items()
                )
                for found, wanted in zip(actual, expected, strict=True)
            )
        )
    return bool(normalized(actual) == normalized(expected))


def grade(
    case: Case,
    extraction: Extraction | None,
    decision: Decision | None,
    *,
    weights: SeverityWeights | None = None,
) -> dict[str, Any]:
    if case.labels.status != "reviewed":
        return {"graded": False, "reason": "Labels are provisional"}
    fields: dict[str, bool] = {}
    if case.labels.video_type is not None:
        fields["video_type"] = (
            extraction is not None and extraction.video_type == case.labels.video_type
        )
    for key, acceptable in case.labels.fields.items():
        if key not in Extraction.model_fields:
            raise ValueError(f"Unknown annotated extraction field: {key}")
        actual_field = extraction.model_dump()[key] if extraction is not None else None

        fields[key] = extraction is not None and any(
            field_matches(key, actual_field, value) for value in acceptable
        )
    if case.labels.forbidden_original_song_names:
        forbidden = {normalized(name) for name in case.labels.forbidden_original_song_names}
        fields["original_song_names_no_section_labels"] = extraction is not None and not any(
            normalized(name) in forbidden for name in extraction.original_song_names
        )
    action = decision.action if decision else None
    target = expected_action(case)
    retrieval_miss = case.labels.outcome == "match" and target == "review"
    decision_valid = bool(decision and extraction)
    if decision and extraction:
        try:
            validate_decision(case, extraction, decision)
        except ValueError:
            decision_valid = False
    valid_match = bool(
        decision_valid
        and decision
        and action == "match"
        and decision.matches in available_matches(case)
    )
    version_mismatch = bool(
        decision_valid
        and decision
        and action == "match"
        and not valid_match
        and decision.matches in case.labels.related_version_matches
    )
    decision_correct = bool(
        decision_valid and decision and action == target and (target != "match" or valid_match)
    )
    stub_metadata_correct = None
    if case.labels.outcome == "stub":
        stub_metadata_correct = stub_ready(extraction) and all(
            fields.get(key, False) for key in case.labels.stub_fields
        )
    outcome_correct = decision_correct and (
        stub_metadata_correct if case.labels.outcome == "stub" else True
    )
    # One cost per case: missed-match/error diagnostics may overlap, penalties do not.
    # Retain the cost of a harmful parseable proposal even when validation rejects it.
    if outcome_correct:
        category = "correct"
    elif version_mismatch:
        category = "version_mismatch"
    elif action in {"match", "stub", "exclude"}:
        category = {
            "match": "false_match",
            "stub": "false_stub",
            "exclude": "mistaken_exclusion",
        }[action]
    elif decision_valid and action == "review":
        category = "unnecessary_review"
    else:
        category = "failure"
    weights = weights or SeverityWeights()
    penalty = 0.0 if category == "correct" else getattr(weights, category)
    return {
        "graded": True,
        "grader_version": GRADER_VERSION,
        "catalog_outcome": case.labels.outcome,
        "expected_action": target,
        "predicted_action": action,
        "decision_valid": decision_valid,
        "retrieval_miss": retrieval_miss,
        "decision_correct": decision_correct,
        "outcome_correct": outcome_correct,
        "severity_category": category,
        "severity_penalty": penalty,
        "stub_metadata_correct": stub_metadata_correct,
        "false_stub": action == "stub" and case.labels.outcome != "stub",
        "unnecessary_review": action == "review" and target in {"match", "stub", "exclude"},
        "missed_match": target == "match" and not valid_match,
        "fields": fields,
        "match_correct": valid_match if target == "match" else None,
        "false_accept": action == "match" and not valid_match,
        "version_mismatch": version_mismatch,
        "accepted": action == "match",
        "all_annotated_fields_correct": all(fields.values()) if fields else None,
    }
