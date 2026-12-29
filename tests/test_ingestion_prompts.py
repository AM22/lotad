import hashlib

from lotad.agents.shared_prompts import prompt_text


def test_selected_prompt_revision_from_pr64():
    # Latest extraction at a17daac, paired with base feedback + the frozen b979524 v2 addendum.
    assert hashlib.sha256(prompt_text("simplified").encode()).hexdigest() == (
        "4cfbc4b63ab9273e69c4d1530d79e39f9226d8eeba6ffdc5c978470c70eead25"
    )
    assert hashlib.sha256(prompt_text("feedback").encode()).hexdigest() == (
        "afe06c12361b25febc1088a1ea808f0dd0974ee3ca6e8f84584a5b54d3ef8ace"
    )


def test_production_excerpt_schema_and_legacy_task_compatibility():
    from lotad.agents.shared_contracts import Extraction, IngestionExtraction, strict_schema
    from lotad.agents.shared_extraction import VideoClassification, VideoType
    from lotad.agents.shared_prompts import ingestion_prompt_text

    assert "preview" in strict_schema(Extraction)["properties"]["video_type"]["enum"]
    values = strict_schema(IngestionExtraction)["properties"]["video_type"]["enum"]
    assert "excerpt" in values and "preview" not in values
    parsed = IngestionExtraction(video_type="preview", confidence_in_classification="HIGH")
    assert parsed.video_type == "excerpt"
    assert VideoClassification(video_type="preview").video_type == VideoType.EXCERPT
    assert (
        VideoClassification(video_type="preview").model_dump(mode="json")["video_type"] == "excerpt"
    )
    for name in ["simplified", "feedback"]:
        prompt = ingestion_prompt_text(name)
        assert (
            "promotional music video (PV)" in prompt
            and "complete recording is single_song" in prompt
        )
