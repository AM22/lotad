"""Select and close the configured production ingestion backend."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

from lotad.agents.claude_extractor import ClaudeExtractor
from lotad.agents.openai_extractor import OpenAIExtractor
from lotad.agents.shared_extraction import BaseExtractor
from lotad.config import Settings
from lotad.ingestion.touhoudb_client import TouhouDBClient

if TYPE_CHECKING:
    from lotad.ingestion.youtube_client import YouTubeClient


@asynccontextmanager
async def ingestion_extractor(
    settings: Settings, tdb: TouhouDBClient, youtube: YouTubeClient | None = None
) -> AsyncIterator[BaseExtractor]:
    if settings.ingestion_llm_backend == "openai_feedback":
        extractor: BaseExtractor = OpenAIExtractor(settings, tdb, youtube_client=youtube)
    else:
        extractor = ClaudeExtractor(settings, tdb, youtube_client=youtube)
    try:
        yield extractor
    finally:
        await extractor.aclose()
