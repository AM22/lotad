"""Unit tests for the YouTube client — no API key required."""

from __future__ import annotations

import pytest

from lotad.ingestion.youtube_client import PlaylistItem, _parse_iso8601_duration

# ---------------------------------------------------------------------------
# ISO 8601 duration parser
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("PT3M45S", 225),
        ("PT1H2M3S", 3723),
        ("PT30S", 30),
        ("PT1H", 3600),
        ("PT0S", 0),
    ],
)
def test_parse_iso8601_duration(raw, expected):
    assert _parse_iso8601_duration(raw) == expected


def test_parse_iso8601_duration_invalid():
    assert _parse_iso8601_duration("not-a-duration") is None


# ---------------------------------------------------------------------------
# PlaylistItem availability detection
# ---------------------------------------------------------------------------


def test_playlist_item_available_by_default():
    """Normal videos should be marked available."""
    item = PlaylistItem(video_id="abc12345678", title="Bad Apple!! feat.nomico")
    assert item.is_available is True


@pytest.mark.parametrize("stub_title", ["Deleted video", "Private video"])
def test_playlist_item_stub_titles_detected(stub_title):
    """
    Deleted and private stubs use reserved titles; is_available should be False.

    This is set by the YouTubeClient during playlist iteration, but we also
    verify that PlaylistItem itself carries the flag correctly when constructed
    with is_available=False.
    """
    item = PlaylistItem(video_id="abc12345678", title=stub_title, is_available=False)
    assert item.is_available is False


@pytest.fixture
def youtube():
    from unittest.mock import MagicMock

    from lotad.ingestion.youtube_client import YouTubeClient

    client = YouTubeClient.__new__(YouTubeClient)
    client._service = MagicMock()
    return client


@pytest.mark.parametrize("raw", [None, "", "invalid", "2019-12-11", "2019-12-11T01:52:31"])
def test_missing_or_unzoned_publication_date_is_unknown(raw):
    from lotad.ingestion.youtube_client import _parse_published_at

    assert _parse_published_at(raw) is None


def test_get_video_normalizes_publication_timestamp_to_utc(youtube):
    from datetime import UTC, datetime

    youtube._service.videos.return_value.list.return_value.execute.return_value = {
        "items": [{"snippet": {"publishedAt": "2019-12-11T01:52:31+09:00"}}]
    }
    video = youtube.get_video("abcdefghijk")
    assert video.published_at == datetime(2019, 12, 10, 16, 52, 31, tzinfo=UTC)


@pytest.mark.parametrize("video_date", [None, "2019-12-11T01:52:31Z"])
def test_playlist_date_is_video_publication_never_playlist_insertion(youtube, video_date):
    youtube._service.playlistItems.return_value.list.return_value.execute.return_value = {
        "items": [
            {
                "snippet": {
                    "resourceId": {"videoId": "abcdefghijk"},
                    "publishedAt": "2026-12-01T00:00:00Z",
                },
                "contentDetails": {"videoPublishedAt": video_date},
            }
        ]
    }
    youtube._service.videos.return_value.list.return_value.execute.return_value = {"items": []}
    (item,) = youtube.list_playlist_items("PL1")
    assert (item.published_at.date().isoformat() if item.published_at else None) == (
        "2019-12-11" if video_date else None
    )


def test_publication_date_backfill_batches_and_ignores_unavailable_videos(youtube):
    endpoint = youtube._service.videos.return_value.list
    endpoint.return_value.execute.side_effect = [
        {
            "items": [
                {"id": "v0", "snippet": {"publishedAt": "2019-12-11T01:52:31Z"}},
                {"id": "v1", "snippet": {}},
                {"id": "v2", "snippet": {"publishedAt": "invalid"}},
            ]
        },
        {"items": []},
    ]
    dates = youtube.get_video_publication_dates([f"v{i}" for i in range(51)] + ["v0"])
    assert list(dates) == ["v0"]
    assert endpoint.call_count == 2
    assert len(endpoint.call_args_list[0].kwargs["id"].split(",")) == 50
    assert endpoint.call_args_list[1].kwargs["id"] == "v50"


def test_publication_date_backfill_stops_after_optional_lookup_fails(youtube):
    endpoint = youtube._service.videos.return_value.list
    endpoint.return_value.execute.side_effect = TimeoutError("network unavailable")
    assert youtube.get_video_publication_dates([f"v{i}" for i in range(60)]) == {}
    assert endpoint.call_count == 1
