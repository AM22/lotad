import pytest

from lotad.benchmark.models import (
    Candidate,
    Case,
    Dataset,
    Matrix,
    ModelSpec,
    Prices,
    Video,
)


@pytest.fixture
def model():
    return ModelSpec(
        name="test",
        provider="anthropic",
        model="test-model",
        efforts=["low"],
        thinking="disabled",
        prices=Prices(input=1, output=5, cache_read=0.1, cache_write=1.25),
    )


@pytest.fixture
def matrix(model):
    return Matrix(
        version="test",
        prices_as_of="2026-12-05",
        source_urls=[],
        models=[model],
        prompts=["simplified"],
        feedback=[False, True],
    )


@pytest.fixture
def case():
    return Case(
        id="case",
        tags=["test"],
        selection_reason="SECRET_LABEL",
        historical={"answer": "SECRET_HISTORY"},
        video=Video(video_id="abcdefghijk", title="Source song", description="source evidence"),
        candidates=[Candidate(id=42, name="Source song")],
        candidates_frozen=True,
    )


@pytest.fixture
def dataset(case):
    return Dataset(name="test", captured_at="today", selection_notes="test", cases=[case])
