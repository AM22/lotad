import pytest
from pydantic import ValidationError

from lotad.benchmark.matching import expected_action, grade, rules_decision, validate_decision
from lotad.benchmark.models import (
    Candidate,
    Decision,
    Extraction,
    Labels,
    ModelSpec,
    SeverityWeights,
    Usage,
)
from lotad.benchmark.prompting import extraction_input, feedback_input
from lotad.benchmark.providers import (
    build_request,
    parse_response,
    usage_from_response,
)

from .helpers import extraction, response, reviewed_labels, usable_extraction


def test_controls_and_cache_are_explicit(model):
    payload = build_request(model, "low", "instructions", "evidence", Extraction, 4096, True)
    assert payload["thinking"] == {"type": "disabled"}
    assert payload["system"][0]["cache_control"] == {"type": "ephemeral"}
    assert payload["output_config"]["effort"] == "low"
    schema = payload["output_config"]["format"]["schema"]
    assert set(schema["required"]) == set(schema["properties"])
    with pytest.raises(ValidationError, match="thinking off"):
        ModelSpec(**{**model.model_dump(), "provider": "openai", "efforts": ["low", "medium"]})
    luna = ModelSpec(**{**model.model_dump(), "provider": "openai", "efforts": ["none"]})
    request = build_request(luna, "none", "instructions", "evidence", Extraction, 4096, True)
    assert request["reasoning"] == {"effort": "none"}
    assert request["prompt_cache_options"] == {"mode": "implicit", "ttl": "30m"}
    assert request["store"] is False


def test_cache_and_reasoning_costs_are_not_double_counted(model):
    raw = {
        "usage": {
            "input_tokens": 1000,
            "input_tokens_details": {"cached_tokens": 500, "cache_write_tokens": 300},
            "output_tokens": 100,
            "output_tokens_details": {"reasoning_tokens": 60},
        }
    }
    u = usage_from_response("openai", raw)
    assert u == Usage(
        input_tokens=200,
        cache_read_tokens=500,
        cache_write_tokens=300,
        output_tokens=100,
        reasoning_tokens=60,
    )
    assert u.cost(model.prices) == pytest.approx((200 + 50 + 375 + 500) / 1e6)
    a = usage_from_response("anthropic", response(extraction()))
    assert a.input_tokens == 200 and a.cache_read_tokens == 80 and a.cache_write_tokens == 20
    with pytest.raises(ValueError, match="Missing usage"):
        usage_from_response("openai", {})


@pytest.mark.parametrize("provider", ["anthropic", "openai"])
def test_truncated_even_when_json_happens_to_parse(model, provider):
    if provider == "anthropic":
        raw = response(extraction(), "max_tokens")
    else:
        model = ModelSpec(**{**model.model_dump(), "provider": "openai", "efforts": ["none"]})
        raw = {
            "status": "incomplete",
            "incomplete_details": {"reason": "max_output_tokens"},
            "usage": {"input_tokens": 10, "output_tokens": 4096},
            "output": [
                {
                    "type": "message",
                    "content": [{"type": "output_text", "text": extraction().model_dump_json()}],
                }
            ],
        }
    result = parse_response(model, raw, Extraction)
    assert result["status"] == "truncated" and result["value"] is None
    assert result["cost_usd"] > 0


def test_gold_and_history_never_reach_models(case):
    case.labels = Labels(
        fields={"song_title": ["SECRET_GOLD"]},
        rationale="SECRET_REASON",
        review_flags=["SECRET_FLAG"],
        verification_refs=["SECRET_AUDIT"],
        evidence=["SECRET_EVIDENCE"],
        reference_facts={"song_title": "SECRET_REFERENCE"},
        input_limits=["SECRET_LIMIT"],
    )
    for text in [extraction_input(case), feedback_input(case, extraction())]:
        assert "SECRET" not in text
        assert "source evidence" in text
    assert "song:42" in feedback_input(case, extraction())


def test_bad_ids_and_false_accepts(case):
    with pytest.raises(ValueError, match="outside"):
        validate_decision(
            case, extraction(), Decision(action="match", matches=["song:9"], reason="x")
        )
    assert grade(case, extraction(), None)["graded"] is False
    case.labels = Labels(
        status="reviewed",
        outcome="review",
        reviewer="human",
        evidence=["source checked"],
        acceptable_matches=[[]],
        fields={"song_title": ["Source song"]},
    )
    g = grade(case, extraction(), Decision(action="match", matches=["song:42"], reason="x"))
    assert g["false_accept"] and not g["match_correct"]
    assert grade(case, extraction(), Decision(action="review", reason="uncertain"))[
        "outcome_correct"
    ]
    assert not grade(case, None, None)["match_correct"]
    with pytest.raises(ValidationError, match="abstention"):
        Labels(acceptable_matches=[])


def test_album_and_composite_decisions_preserve_recording_boundaries(case):
    case.candidates = [
        Candidate(id=1, entity_type="album", name="Album"),
        Candidate(id=2, name="First"),
        Candidate(id=3, name="Second"),
    ]
    album = Extraction(
        video_type="full_album", confidence_in_classification="HIGH", album_title="Album"
    )
    assert rules_decision(case, album).matches == ["album:1"]
    composite = Extraction(
        video_type="composite_tracks",
        confidence_in_classification="HIGH",
        tracks=[{"title": "First"}, {"title": "Second"}],
    )
    decision = rules_decision(case, composite)
    assert decision.matches == ["song:2", "song:3"]
    with pytest.raises(ValueError, match="every identified"):
        validate_decision(
            case, composite, Decision(action="match", matches=["song:2"], reason="partial")
        )
    case.labels = Labels(
        status="reviewed",
        outcome="match",
        catalog_status="present",
        reviewer="test",
        evidence=["tracklist"],
        fields={"tracks": [composite.model_dump()["tracks"]]},
        acceptable_matches=[["song:2", "song:3"]],
    )
    assert grade(case, composite, decision)["fields"]["tracks"]
    composite.tracks.reverse()
    decision.matches.reverse()
    g = grade(case, composite, decision)
    assert not g["fields"]["tracks"] and not g["match_correct"]


@pytest.mark.parametrize("expected", ["match", "stub", "review", "exclude"])
@pytest.mark.parametrize("predicted", ["match", "stub", "review", "exclude"])
def test_four_outcomes_are_distinct(case, expected, predicted):
    case.labels = reviewed_labels(expected)
    decision = Decision(
        action=predicted, matches=["song:42"] if predicted == "match" else [], reason="test"
    )
    g = grade(case, usable_extraction(), decision)
    assert g["decision_correct"] == (expected == predicted)
    assert g["outcome_correct"] == (expected == predicted)
    assert g["false_accept"] == (predicted == "match" and expected != "match")
    assert g["false_stub"] == (predicted == "stub" and expected != "stub")
    assert g["unnecessary_review"] == (predicted == "review" and expected != "review")
    assert g["missed_match"] == (expected == "match" and predicted != "match")
    penalties = {
        "match": {"match": 0, "stub": 2, "review": 1, "exclude": 2},
        "stub": {"match": 10, "stub": 0, "review": 1, "exclude": 2},
        "review": {"match": 10, "stub": 2, "review": 0, "exclude": 2},
        "exclude": {"match": 10, "stub": 2, "review": 1, "exclude": 0},
    }
    assert g["severity_penalty"] == penalties[expected][predicted]


@pytest.mark.parametrize(
    ("change", "valid"),
    [
        ({"arranger_names": ["Uncredited uploader"]}, True),
        ({"original_song_names": ["Wrong source"]}, True),
        ({"song_title": "Wrong recording"}, True),
        ({"arranger_names": []}, False),
        ({"original_song_names": []}, False),
        ({"video_type": "full_album"}, False),
    ],
)
def test_stub_requires_correct_usable_metadata(case, change, valid):
    case.labels = reviewed_labels("stub")
    extracted = usable_extraction().model_copy(update=change)
    g = grade(case, extracted, Decision(action="stub", reason="new recording"))
    assert g["decision_valid"] == valid
    assert g["decision_correct"] == valid
    assert not g["stub_metadata_correct"]
    assert not g["outcome_correct"]
    assert g["severity_penalty"] == 2
    assert g["severity_category"] == "false_stub"


def test_catalog_match_outside_pool_is_retrieval_miss_not_stub(case):
    case.labels = reviewed_labels("match")
    case.labels.acceptable_matches = [["song:99"]]
    assert expected_action(case) == "review"
    g = grade(case, usable_extraction(), Decision(action="review", reason="missing candidate"))
    assert g["outcome_correct"] and g["retrieval_miss"]
    assert g["severity_penalty"] == 0
    assert g["match_correct"] is None
    assert not g["unnecessary_review"] and not g["missed_match"]
    stub = grade(case, usable_extraction(), Decision(action="stub", reason="empty search"))
    assert stub["false_stub"] and not stub["outcome_correct"]
    outside = grade(
        case, usable_extraction(), Decision(action="match", matches=["song:99"], reason="leaked ID")
    )
    assert not outside["decision_valid"] and not outside["outcome_correct"]
    assert outside["severity_penalty"] == 10
    case.labels.acceptable_matches.append(["song:42"])
    assert expected_action(case) == "match"
    assert grade(
        case, usable_extraction(), Decision(action="match", matches=["song:42"], reason="alias")
    )["match_correct"]


@pytest.mark.parametrize("outcome", ["match", "stub", "review", "exclude"])
def test_failures_never_receive_outcome_credit(case, outcome):
    case.labels = reviewed_labels(outcome)
    assert not grade(case, None, None)["outcome_correct"]
    assert not grade(case, usable_extraction(), None)["outcome_correct"]
    decision = Decision(action="review", reason="failed extraction")
    assert not grade(case, None, decision)["outcome_correct"]
    assert grade(case, None, None)["severity_category"] == "failure"
    assert grade(case, None, None)["severity_penalty"] == 1
    case.labels.status = "provisional"
    assert grade(case, usable_extraction(), decision) == {
        "graded": False,
        "reason": "Labels are provisional",
    }


def test_uncertain_labels_cannot_be_promoted_without_review():
    labels = reviewed_labels("stub").model_dump()
    with pytest.raises(ValidationError, match="cleared review flags"):
        Labels(**{**labels, "review_flags": ["Confirm uploader authorship"]})
    with pytest.raises(ValidationError, match="dated search evidence"):
        Labels(**{**labels, "checked_at": None})
    with pytest.raises(ValidationError, match="dated search evidence"):
        Labels(**{**labels, "stub_fields": ["unannotated"]})
    with pytest.raises(ValidationError, match="Catalog IDs"):
        Labels(acceptable_matches=[["song:<script>"]])
    with pytest.raises(ValidationError):
        Decision(action="no_match", reason="Legacy abstention cannot imply a usable stub")


@pytest.mark.parametrize("value", [-1, 0, float("nan"), float("inf")])
def test_severity_weights_must_be_positive_and_finite(value):
    with pytest.raises(ValidationError):
        SeverityWeights(false_match=value)
