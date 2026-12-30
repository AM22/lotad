import json
from pathlib import Path
from urllib.parse import urlsplit

import pytest
from pydantic import ValidationError

from lotad.benchmark.context import CommentSupplement, with_comments
from lotad.benchmark.matching import grade, rules_decision
from lotad.benchmark.models import (
    Candidate,
    Decision,
    Extraction,
    Labels,
    Matrix,
    SeverityWeights,
    read_dataset,
    variants,
)
from lotad.benchmark.prompting import extraction_input, feedback_input
from lotad.benchmark.runner import evidence_hash

from .corpus_helpers import composite_fixture, reviewed_case
from .helpers import reviewed_labels


def test_committed_corpus_is_reviewed_and_matrix_is_supported():
    root = Path(__file__).parents[2] / "benchmarks" / "ingestion"
    dataset = read_dataset(root / "cases.json")
    selection = json.loads((root / "selection.json").read_text())
    assert {c.id for c in dataset.cases} == {f"task-{e['task_id']}" for e in selection}
    assert all(c.labels.status == "reviewed" and c.labels.reviewer for c in dataset.cases)
    assert all(not c.labels.review_flags for c in dataset.cases)
    assert {"task-1210", "task-312"} <= {c.id for c in dataset.cases}
    matrix = Matrix.model_validate_json((root / "matrix.json").read_text())
    assert len(variants(matrix)) == 24


@pytest.mark.parametrize("case_id", ["task-312", "task-998"])
def test_composite_grading_ignores_compilation_title_and_unannotated_track_credits(case_id):
    case, extracted, decision = composite_fixture(case_id)
    assert extracted.song_title is None
    original = grade(case, extracted, decision)
    assert original["fields"]["tracks"] and original["outcome_correct"]
    extracted.song_title = "Uploader's compilation name"
    for track in extracted.tracks[::2]:
        track.circle_name = "Inherited circle credit"
    changed = grade(case, extracted, decision)
    assert "song_title" not in changed["fields"]
    assert changed == original


@pytest.mark.parametrize("mistake", ["title", "time", "no_time", "order", "missing", "extra"])
def test_myon_tracks_require_correct_titles_timestamps_count_and_order(mistake):
    case, extracted, decision = composite_fixture("task-312")
    if mistake == "title":
        extracted.tracks[4].title = "Wrong song"
    elif mistake == "time":
        extracted.tracks[4].timestamp_seconds += 1
    elif mistake == "no_time":
        extracted.tracks[4].timestamp_seconds = None
    elif mistake == "order":
        extracted.tracks.reverse()
    elif mistake == "missing":
        extracted.tracks.pop()
    else:
        extracted.tracks.append(extracted.tracks[0].model_copy())
    g = grade(case, extracted, decision)
    assert not g["fields"]["tracks"]
    if mistake == "time":
        # Timestamp extraction and catalog-ID decision accuracy are distinct metrics.
        assert g["outcome_correct"] and g["severity_penalty"] == 0


def test_reviewed_composites_annotate_actual_recordings_not_section_markers():
    dataset = read_dataset(Path(__file__).parents[2] / "benchmarks/ingestion/cases.json")
    composites = {c.id: c for c in dataset.cases if c.labels.video_type == "composite_tracks"}
    assert set(composites) == {"task-312", "task-998"}
    for case_id, count in [("task-312", 7), ("task-998", 26)]:
        case = composites[case_id]
        assert case.labels.status == "reviewed"
        assert "song_title" not in case.labels.fields
        tracks = case.labels.fields["tracks"][0]
        assert len(tracks) == count
        assert all(set(t) == {"title", "timestamp_seconds"} for t in tracks)
        assert all(t["title"] in case.video.description for t in tracks)
        times = [t["timestamp_seconds"] for t in tracks]
        assert times[0] == 0 and times == sorted(set(times))
        assert times[-1] < case.video.duration_seconds
        if case.labels.outcome == "match":
            assert len(case.labels.acceptable_matches[0]) == count
    assert [t["timestamp_seconds"] for t in composites["task-312"].labels.fields["tracks"][0]] == [
        0,
        270,
        667,
        1172,
        1512,
        1836,
        2422,
    ]
    assert not composites["task-998"].labels.review_flags
    medley = next(c for c in dataset.cases if c.id == "task-6328")
    assert medley.labels.outcome == "review"
    assert medley.labels.video_type is None and "tracks" not in medley.labels.fields


def test_severity_weights_reject_typos_and_support_partial_overrides():
    with pytest.raises(ValidationError):
        SeverityWeights(false_matches=10)
    assert SeverityWeights(false_match=12.5).model_dump() == {
        "unnecessary_review": 1,
        "false_stub": 2,
        "false_match": 12.5,
        "version_mismatch": 2,
        "failure": 1,
        "mistaken_exclusion": 2,
    }
    root = Path(__file__).parents[2] / "benchmarks" / "ingestion"
    assert (
        SeverityWeights.model_validate_json((root / "severity-weights.json").read_text())
        == SeverityWeights()
    )


def test_all_reviewed_labels_have_traceable_evidence():
    root = Path(__file__).parents[2] / "benchmarks" / "ingestion"
    dataset = read_dataset(root / "cases.json")
    audit = json.loads((root / "catalog-evidence.json").read_text())
    assert len(dataset.cases) == 44
    for case in dataset.cases:
        labels = case.labels
        assert labels.outcome and labels.rationale and labels.checked_at and labels.evidence
        assert labels.status == "reviewed" and labels.reviewer
        if labels.catalog_status == "not_applicable":
            assert labels.outcome == "exclude"
            assert labels.acceptable_matches == [[]] and not labels.related_version_matches
            assert not labels.verification_refs
            continue
        assert labels.verification_refs
        assert set(labels.verification_refs) <= set(audit["cases"][case.id])
        verified = set()
        for ref in labels.verification_refs:
            entry = audit["requests"][ref]
            path = urlsplit(entry["url"]).path
            assert entry["status"] == 200
            for item in entry["items"]:
                if path.startswith("/api/songs"):
                    verified.add(f"song:{item['id']}")
                elif path.startswith("/api/albums"):
                    verified.add(f"album:{item['id']}")
                    verified.update(f"song:{track['id']}" for track in item["tracks"])
        for expected in [*labels.acceptable_matches, *labels.related_version_matches]:
            assert set(expected) <= verified, case.id


def test_explicit_xfd_is_excluded_without_prior_enrichment():
    dataset = read_dataset(Path(__file__).parents[2] / "benchmarks/ingestion/cases.json")
    case = next(c for c in dataset.cases if c.id == "task-16848")
    assert case.historical["classification"] == {} and case.historical["match"] == {}
    assert case.candidates_frozen and not case.candidates
    assert "クロスフェード" in case.video.title
    assert "クロスフェードデモ" in case.video.description
    assert case.labels.outcome == "exclude" and case.labels.video_type == "preview"
    extracted = Extraction(
        video_type="preview",
        confidence_in_classification="HIGH",
        album_title="Bullet of Darkness",
        circle_name="AIR WINDOW",
    )
    decision = rules_decision(case, extracted)
    assert decision.action == "exclude"
    result = grade(case, extracted, decision)
    assert result["outcome_correct"] and result["severity_penalty"] == 0
    assert all(result["fields"].values())
    wrong = extracted.model_copy(update={"video_type": "full_album"})
    assert not grade(case, wrong, rules_decision(case, wrong))["outcome_correct"]
    original = dataset.model_copy(update={"cases": dataset.cases[:-1]})
    assert evidence_hash(original) == (
        "c75ecaf5351be3f025ce80838fe3be39fa2fc0def2b168b232a493c58a27f308"
    )


def test_known_version_mismatch_is_still_wrong_but_less_severe():
    case = reviewed_case("task-5992")
    extracted = Extraction(video_type="single_song", confidence_in_classification="MEDIUM")
    older = Decision(action="match", matches=["song:159147"], reason="Only older version found")
    result = grade(case, extracted, older)
    assert result["false_accept"] and not result["outcome_correct"]
    assert result["version_mismatch"] and result["severity_category"] == "version_mismatch"
    assert result["severity_penalty"] == 2
    assert (
        grade(case, extracted, older, weights=SeverityWeights(version_mismatch=3))[
            "severity_penalty"
        ]
        == 3
    )
    cautious = grade(case, extracted, Decision(action="review", reason="Version differs"))
    assert cautious["outcome_correct"] and cautious["severity_penalty"] == 0
    # The allowance applies to a specific valid selection, not arbitrary same-title songs.
    case.candidates.append(Candidate(id=42, name="무위자연"))
    other = grade(
        case, extracted, Decision(action="match", matches=["song:42"], reason="Same title")
    )
    assert other["severity_penalty"] == 10 and not other["version_mismatch"]
    invalid = grade(case, extracted.model_copy(update={"video_type": "preview"}), older)
    assert invalid["severity_penalty"] == 10 and not invalid["version_mismatch"]
    case.candidates = []
    assert grade(case, extracted, older)["severity_penalty"] == 10
    with pytest.raises(ValidationError, match="distinct from correct"):
        Labels.model_validate(
            {**reviewed_labels("match").model_dump(), "related_version_matches": [["song:42"]]}
        )


def test_release_title_and_ambiguous_artist_roles_follow_review():
    case = reviewed_case("task-3033")
    extracted = Extraction(
        video_type="single_song",
        confidence_in_classification="HIGH",
        song_title="蛍狩り",
        arranger_names=["Escarmew"],
    )
    assert grade(case, extracted, None)["fields"]["song_title"]
    extracted.song_title = "반딧불이 잡기 놀이"
    assert not grade(case, extracted, None)["fields"]["song_title"]
    case = reviewed_case("task-9910")
    for names, correct in [(["Maswaki"], True), ([], True), (["baba seimajo"], False)]:
        extracted.arranger_names = names
        assert grade(case, extracted, None)["fields"]["arranger_names"] == correct


def test_reference_only_facts_are_not_text_extraction_targets():
    promo = reviewed_case("task-2157")
    assert promo.labels.reference_facts["catalog_matches"] == ["song:175843"]
    assert promo.labels.video_type is None and "song_title" not in promo.labels.fields
    extracted = Extraction(video_type="unknown", confidence_in_classification="LOW")
    assert grade(promo, extracted, Decision(action="review", reason="Insufficient evidence"))[
        "outcome_correct"
    ]
    assert not grade(promo, extracted, Decision(action="exclude", reason="Guess XFD"))[
        "outcome_correct"
    ]
    assert "幻想時計" not in extraction_input(promo)
    assert "song:175843" not in feedback_input(promo, extracted)
    for case_id in ["task-9487", "task-3036"]:
        case = reviewed_case(case_id)
        assert case.labels.reference_facts["original_song_names"]
        assert "original_song_names" not in grade(case, extracted, None)["fields"]
    source = reviewed_case("task-9301")
    assert source.labels.reference_facts["is_original_composition"] is True
    assert source.labels.fields["is_original_composition"] == [None]


def test_medley_sections_must_not_become_originals():
    case = reviewed_case("task-6328")
    extracted = Extraction(
        video_type="single_song",
        confidence_in_classification="MEDIUM",
        original_song_names=["エクステンドアッシュ ～ 蓬莱人"],
    )
    assert grade(case, extracted, None)["fields"]["original_song_names_no_section_labels"]
    for title in ["Person of Hourai", "Extend Ash ~ Person of Hourai"]:
        extracted.original_song_names = [title]
        assert grade(case, extracted, None)["fields"]["original_song_names_no_section_labels"]
    for marker in case.labels.forbidden_original_song_names:
        extracted.original_song_names = [marker]
        assert not grade(case, extracted, None)["fields"]["original_song_names_no_section_labels"]
    assert (
        "original_song_names_no_section_labels"
        not in grade(reviewed_case("task-312"), extracted, None)["fields"]
    )


def test_comments_condition_changes_only_explicit_inputs_and_labels():
    root = Path(__file__).parents[2] / "benchmarks/ingestion"
    base = read_dataset(root / "cases.json")
    supplement = CommentSupplement.model_validate_json(
        (root / "comment-supplement.json").read_text()
    )
    before = evidence_hash(base)
    expanded = with_comments(base, supplement)
    assert evidence_hash(base) == before == supplement.base_evidence_hash
    assert evidence_hash(expanded) != before
    assert all(not c.video.comments for c in base.cases)
    for original, changed in zip(base.cases, expanded.cases, strict=True):
        assert original.candidates == changed.candidates
        assert original.video.description == changed.video.description
        if original.id not in supplement.cases:
            assert original == changed
    kaged = next(c for c in expanded.cases if c.id == "task-5051")
    assert kaged.labels.outcome == "stub" and kaged.labels.fields["is_original_composition"] == [
        False
    ]
    assert "best legend of kage ever" in extraction_input(kaged)
    assert "best legend of kage ever" not in extraction_input(reviewed_case("task-5051"))
    assert reviewed_case("task-5051").labels.fields["is_original_composition"] == [None]
    extracted = Extraction(
        video_type="single_song",
        confidence_in_classification="HIGH",
        song_title="KAGED In",
        arranger_names=["Wookywok"],
        original_song_names=["Legend of Kage"],
        is_original_composition=False,
    )
    assert grade(kaged, extracted, Decision(action="stub", reason="Comment names source"))[
        "outcome_correct"
    ]
    medley = next(c for c in expanded.cases if c.id == "task-3702")
    assert len(medley.video.comments) == 3 and "tracks" not in medley.labels.fields
    assert "original_song_names" in medley.labels.fields
    assert "original_song_names" not in reviewed_case("task-3702").labels.fields
    assert medley.labels.outcome == "review"  # comments do not establish the creator
    with pytest.raises(ValueError, match="frozen source evidence"):
        with_comments(expanded, supplement)
    supplement.cases["unknown"] = supplement.cases["task-5051"]
    with pytest.raises(ValueError, match="Unknown comment case"):
        with_comments(base, supplement)
