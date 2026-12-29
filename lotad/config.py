"""Central configuration loaded from environment variables / .env file."""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path
from typing import Literal

from dotenv import load_dotenv
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

load_dotenv()


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8")

    database_url: str = Field(..., description="PostgreSQL DSN, e.g. postgresql+psycopg://...")

    anthropic_api_key: str = Field(default="", repr=False, description="Key for legacy Claude mode")
    openai_api_key: str = Field(default="", repr=False, description="Key for OpenAI feedback mode")
    ingestion_llm_backend: Literal["openai_feedback", "claude_legacy"] = "openai_feedback"
    openai_model: str = "gpt-6-luna"
    openai_reasoning_effort: Literal["none", "low", "medium", "high"] = "none"
    ingestion_max_output_tokens: int = Field(default=4096, ge=256, le=32768)
    ingestion_prompt_cache: bool = True
    ingestion_fetch_comments: bool = True
    ingestion_feedback_repairs: bool = True
    ingestion_artist_lookup: bool = True
    ingestion_extraction_prompt_path: Path | None = None
    ingestion_feedback_prompt_path: Path | None = None
    anthropic_model: str = Field(
        "claude-sonnet-4-6", description="Model ID for metadata extraction"
    )

    youtube_api_key: str = Field(
        ..., description="YouTube Data API v3 key (read-only, public/unlisted playlists)"
    )

    touhoudb_base_url: str = Field(
        "https://touhoudb.com/api", description="TouhouDB REST API base URL"
    )
    touhoudb_request_timeout: float = Field(
        10.0,
        description=(
            "Per-request timeout in seconds. TouhouDB should respond in <3s under normal load; "
            "10s gives a comfortable margin while keeping failure detection fast."
        ),
    )
    touhoudb_max_retries: int = Field(
        3,
        description="Max retry attempts per TouhouDB request (tenacity exponential back-off).",
    )
    touhoudb_circuit_breaker_threshold: int = Field(
        10, description="Consecutive failures before circuit opens"
    )

    normalization_ttl_hours: int = Field(
        24, description="Hours before normalization metrics are considered stale"
    )

    ingestion_checkpoint_path: str = Field(
        ".lotad_checkpoint.json",
        description="Path to resume token file for interrupted ingestion runs",
    )


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()  # type: ignore[call-arg]
