"""Exercise deterministic match confidence without LLM, network, or database calls."""

from unittest.mock import AsyncMock

import pytest

from lotad.agents.llm_extractor import (
    LLMExtractor,
    VideoClassification,
    VideoType,
    _score_song_candidate,
)
from lotad.db.models import ConfidenceLevel
from lotad.ingestion.touhoudb_models import SongDetail


def _classification():
    return VideoClassification(
        video_type=VideoType.SINGLE_SONG,
        song_title="Aurora",
        circle_name="Moon Circle",
    )


def _candidate(duration):
    return SongDetail(
        id=123,
        name="Aurora",
        artistString="Moon Circle",
        lengthSeconds=duration,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("candidate_duration", "video_duration"),
    [(0, 240), (None, 240), (-1, 240), (240, 0), (240, None), (240, -1), (0, 0)],
)
async def test_unknown_duration_does_not_penalize_confirmed_title_and_circle(
    candidate_duration, video_duration
):
    extractor = object.__new__(LLMExtractor)
    extractor._tdb = AsyncMock()
    extractor._tdb.search_songs.return_value = [_candidate(candidate_duration)]

    result = await extractor._match_single_song(_classification(), video_duration)

    assert result.best_match is not None
    assert result.best_match.touhoudb_id == 123
    assert result.best_match.score == pytest.approx(1.0)
    assert result.confidence == ConfidenceLevel.HIGH
    assert result.score_breakdown["duration"] == 0.0


@pytest.mark.parametrize(
    ("video_duration", "expected_score", "duration_score"),
    [(240, 1.0, 1.0), (276, 0.875, 0.5), (360, 0.75, 0.0)],
)
def test_known_duration_retains_match_bonus_and_mismatch_penalty(
    video_duration, expected_score, duration_score
):
    score, breakdown = _score_song_candidate(_candidate(240), _classification(), video_duration)

    assert score == pytest.approx(expected_score)
    assert breakdown["duration"] == duration_score


@pytest.mark.parametrize(("candidate_duration", "video_duration"), [(0, 0), (None, None)])
def test_unknown_duration_without_identity_evidence_does_not_create_a_match(
    candidate_duration, video_duration
):
    score, _ = _score_song_candidate(
        _candidate(candidate_duration),
        VideoClassification(video_type=VideoType.SINGLE_SONG),
        video_duration,
    )

    assert score == 0.0
