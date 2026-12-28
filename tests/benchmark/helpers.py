from lotad.benchmark.models import (
    Extraction,
    Labels,
)


def extraction():
    return Extraction(
        video_type="single_song", confidence_in_classification="HIGH", song_title="Source song"
    )


def response(value, stop="end_turn"):
    return {
        "model": "test-model",
        "content": [{"type": "text", "text": value.model_dump_json()}],
        "stop_reason": stop,
        "usage": {
            "input_tokens": 200,
            "output_tokens": 100,
            "cache_creation_input_tokens": 20,
            "cache_read_input_tokens": 80,
        },
    }


def reviewed_labels(outcome):
    return Labels(
        status="reviewed",
        outcome=outcome,
        catalog_status="present" if outcome == "match" else "not_found",
        checked_at="2026-12-24",
        reviewer="test reviewer",
        evidence=["Source credits and dated public catalog searches checked"],
        video_type="single_song",
        fields={
            "song_title": ["Source song"],
            "arranger_names": [["Artist A", "Artist B"]],
            "original_song_names": [["Source theme"]],
        },
        stub_fields=["song_title", "arranger_names", "original_song_names"]
        if outcome == "stub"
        else [],
        acceptable_matches=[["song:42"]] if outcome == "match" else [[]],
    )


def usable_extraction():
    return extraction().model_copy(
        update={
            "arranger_names": ["Artist B", "Artist A"],
            "original_song_names": ["Source theme"],
        }
    )
