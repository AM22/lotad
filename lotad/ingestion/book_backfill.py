"""Repair book work identities without rescraping reviewed original metadata."""

from __future__ import annotations

from typing import Any

import sqlalchemy as sa
from sqlalchemy import Connection

from lotad.db.models import original_songs, works
from lotad.db.seeds.works import BOOKS, seed_rows
from lotad.ingestion.touhoudb_client import TouhouDBClient
from lotad.ingestion.touhoudb_models import AlbumSummary


def _release_key(album: AlbumSummary) -> tuple[int, int, int]:
    released = album.releaseDate
    if released is None or released.year is None:
        raise ValueError(f"Cannot order undated TouhouDB album {album.id}")
    return released.year, released.month or 12, released.day or 31


async def find_book_originals(client: TouhouDBClient) -> dict[int, int]:
    """Map canonical book originals to verified soundtrack album IDs."""
    book_ids = {row["touhoudb_id"] for row in BOOKS if "touhoudb_id" in row}
    candidates: set[int] = set()
    for album_id in sorted(book_ids):
        album = await client.get_album(album_id)
        candidates.update(
            track.song.id
            for track in album.tracks
            if track.song is not None and track.song.songType == "Original"
        )
    result: dict[int, int] = {}
    for song_id in sorted(candidates):
        detail = await client.get_song(song_id)
        if detail.originalVersionId is not None or not detail.albums:
            continue
        # A reissue on a book CD must not take an older game's original away from that game.
        oldest = min(detail.albums, key=_release_key)
        if oldest.id in book_ids:
            result[song_id] = oldest.id
    return result


def repair_book_works(
    conn: Connection, source_albums: dict[int, int], *, apply: bool = False
) -> dict[str, Any]:
    """Preview or repair book works and existing originals' work IDs atomically."""
    book_rows = [row for row in BOOKS if "touhoudb_id" in row]
    book_by_album = {row["touhoudb_id"]: row for row in book_rows}
    if not set(source_albums.values()) <= set(book_by_album):
        raise ValueError("Backfill contains an unverified book album")
    work_query = sa.select(works)
    original_query = sa.select(original_songs).where(
        original_songs.c.touhoudb_id.in_(source_albums)
    )
    if apply:
        work_query = work_query.with_for_update()
        original_query = original_query.with_for_update()
    existing_works = [dict(row) for row in conn.execute(work_query).mappings()]
    existing_originals = {
        row["touhoudb_id"]: dict(row) for row in conn.execute(original_query).mappings()
    }
    work_by_name = {row["name"]: row for row in existing_works if row["media_type"] == "BOOK"}
    changes = []
    for song_id, album_id in sorted(source_albums.items()):
        original = existing_originals.get(song_id)
        if original is None:
            continue
        book = book_by_album[album_id]
        work = work_by_name.get(book["name"])
        if work is None or original["work_id"] != work["id"]:
            changes.append(
                {
                    "original_song_id": original["id"],
                    "touhoudb_id": song_id,
                    "name": original["name"],
                    "old_work_id": original["work_id"],
                    "work": book["short_name"],
                    "album_id": album_id,
                }
            )
    report = {
        "new_works": [row["short_name"] for row in book_rows if row["name"] not in work_by_name],
        "album_mappings": [
            {"work": row["short_name"], "album_id": row["touhoudb_id"]}
            for row in book_rows
            if work_by_name.get(row["name"], {}).get("touhoudb_id") != row["touhoudb_id"]
        ],
        "cleared_album_mappings": [
            {"work": row["short_name"], "album_id": row["touhoudb_id"]}
            for row in existing_works
            if row["touhoudb_id"] in book_by_album
            and row["name"] != book_by_album[row["touhoudb_id"]]["name"]
        ],
        "original_work_changes": changes,
        "missing_original_ids": sorted(set(source_albums) - set(existing_originals)),
        "applied": apply,
    }
    if apply:
        seed_rows(conn, book_rows)
        work_ids = {
            row["touhoudb_id"]: row["id"] for row in conn.execute(sa.select(works)).mappings()
        }
        for change in changes:
            conn.execute(
                original_songs.update()
                .where(original_songs.c.id == change["original_song_id"])
                .values(work_id=work_ids[change["album_id"]])
            )
    return report
