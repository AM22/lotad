from pathlib import Path

from lotad.benchmark.matching import expected_action
from lotad.benchmark.models import (
    Decision,
    Extraction,
    Labels,
    read_dataset,
)


def composite_fixture(case_id):
    dataset = read_dataset(Path(__file__).parents[2] / "benchmarks/ingestion/cases.json")
    case = next(c for c in dataset.cases if c.id == case_id)
    # Override reviewer attribution for this synthetic prediction fixture.
    case.labels = Labels.model_validate(
        {
            **case.labels.model_dump(),
            "status": "reviewed",
            "reviewer": "test",
            "review_flags": [],
        }
    )
    extracted = Extraction(
        video_type=case.labels.video_type,
        confidence_in_classification="HIGH",
        **{field: alternatives[0] for field, alternatives in case.labels.fields.items()},
    )
    decision = Decision(
        action=expected_action(case),
        matches=case.labels.acceptable_matches[0] if expected_action(case) == "match" else [],
        reason="test",
    )
    return case, extracted, decision


def reviewed_case(case_id):
    dataset = read_dataset(Path(__file__).parents[2] / "benchmarks/ingestion/cases.json")
    return next(c for c in dataset.cases if c.id == case_id)
