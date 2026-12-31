"""Production-only publication evidence; frozen benchmark inputs stay unchanged."""

from datetime import UTC, datetime

from lotad.agents.shared_contracts import Video


class PublishedVideo(Video):
    published_date: str


def publication_date(value: datetime) -> str:
    # SQLite tests return naive timestamps; persisted values are normalized to UTC.
    return value.replace(tzinfo=value.tzinfo or UTC).astimezone(UTC).date().isoformat()


PUBLICATION_GUIDANCE = """
The supplied published_date is the video's UTC publication date, not necessarily the
recording's release date. If the evidence supports the uploader being this recording's
creator, with no earlier release or reupload evidence, use it as an inferred release_date
(YYYY-MM-DD) and state that inference in extraction_notes. Otherwise leave release_date
unknown unless explicitly supported. Prefer an explicit recording release date, including
relevant catalog evidence, over this fallback; never borrow a date from an unrelated candidate.
""".strip()
