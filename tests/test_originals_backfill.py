"""Targeted original-catalog backfill without external services."""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import pytest
from click.testing import CliRunner

from lotad.cli import originals as originals_module
from lotad.ingestion.touhoudb_models import SongDetail


@pytest.mark.parametrize("dry_run", [False, True])
def test_scrape_explicit_ids_includes_official_arrangements(monkeypatch, dry_run):
    details = {
        107: SongDetail(id=107, name="Snow or Cherry Petal", songType="Arrangement"),
        811: SongDetail(id=811, name="Newshound", songType="Arrangement"),
    }
    client = MagicMock()
    client.get_song = AsyncMock(side_effect=lambda sid: details[sid])
    client.get_songs_by_artist = AsyncMock()
    context = MagicMock()
    context.__aenter__ = AsyncMock(return_value=client)
    context.__aexit__ = AsyncMock(return_value=None)
    engine = MagicMock()
    upsert = MagicMock(return_value=1)
    monkeypatch.setattr(originals_module, "get_settings", MagicMock())
    monkeypatch.setattr(originals_module, "get_engine", lambda: engine)
    monkeypatch.setattr(originals_module.TouhouDBClient, "from_settings", lambda settings: context)
    monkeypatch.setattr(originals_module, "match_work_for_song", lambda albums, conn: None)
    monkeypatch.setattr(originals_module, "upsert_original_song", upsert)
    monkeypatch.setattr(originals_module, "link_original_song_characters", lambda *args: 0)
    monkeypatch.setattr(originals_module, "_resolve_original_song_chain_tasks", lambda conn: 0)

    args = ["scrape", "--song-id", "107", "--song-id", "811", "--song-id", "107"]
    if dry_run:
        args.append("--dry-run")
    result = CliRunner().invoke(originals_module.originals, args)
    assert result.exit_code == 0, result.output
    assert [call.args[0] for call in client.get_song.call_args_list] == [107, 811]
    client.get_songs_by_artist.assert_not_called()
    if dry_run:
        upsert.assert_not_called()
        engine.begin.assert_not_called()
        assert "WOULD INSERT" in result.output
    else:
        assert [call.args[0].id for call in upsert.call_args_list] == [107, 811]
