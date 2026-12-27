"""Read-only evidence capture and public catalog candidate freezing; no ingestion imports."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from typing import Any, Literal

import httpx
import sqlalchemy as sa

from lotad.benchmark.models import Candidate, Case, Dataset, Labels, Video, candidate_key


def from_rows(
    selection: list[dict[str, Any]],
    tasks: list[dict[str, Any]],
    videos: list[dict[str, Any]],
    captured_at: str,
) -> Dataset:
    task_map = {t["id"]: t for t in tasks}
    video_map = {v["id"]: v for v in videos}
    cases = []
    for entry in selection:
        task = task_map[entry["task_id"]]
        video = video_map[task["related_video_id"]]
        data = task.get("data") or {}
        match = data.get("llm_match") or data.get("previous_llm_match") or {}
        classification = data.get("llm_classification") or match.get("classification") or {}
        title = video.get("title") or data.get("title") or ""
        unavailable = title in {"Deleted video", "Private video"}
        if unavailable:
            title = data.get("title") or title
        seeds = []
        video_type = match.get("video_type") or classification.get("video_type")
        entity = "album" if video_type == "full_album" else "song"
        for item in [match.get("best_match"), *match.get("all_candidates", [])]:
            if item and item.get("touhoudb_id"):
                seeds.append(f"{entity}:{item['touhoudb_id']}")
        for item in match.get("track_results", []):
            for c in [item.get("best_match"), *item.get("all_candidates", [])]:
                if c and c.get("touhoudb_id"):
                    seeds.append(f"song:{c['touhoudb_id']}")
        query = classification.get("album_title" if entity == "album" else "song_title")
        queries = [{"entity": entity, "query": query}] if query else []
        if video_type == "composite_tracks":
            queries = [
                {"entity": "song", "query": track["title"]}
                for track in classification.get("tracks", [])
            ]
        cases.append(
            Case(
                id=f"task-{task['id']}",
                task_ids=[task["id"]],
                tags=entry["tags"],
                selection_reason=entry["reason"],
                video=Video(
                    video_id=video["video_id"],
                    title=title,
                    description=video.get("description") or "",
                    channel_name=video.get("channel_name"),
                    duration_seconds=video.get("duration_seconds"),
                    is_album_hint=bool(data.get("is_album")),
                ),
                historical={
                    "task_status": task["status"],
                    "task_type": task["task_type"],
                    "match_confidence": match.get("confidence"),
                    "classification": classification,
                    "match": match,
                    "title_source": "task archive" if unavailable else "video snapshot",
                    "candidate_seeds": sorted(set(seeds)),
                    "candidate_queries": entry.get("queries") or queries,
                },
                labels=Labels(
                    evidence=[
                        "Provisional case selected from source metadata; verify before scoring.",
                        *(
                            [
                                "Unavailable video: archived title and retained description; "
                                "not a complete historical replay."
                            ]
                            if unavailable
                            else []
                        ),
                    ]
                ),
            )
        )
    return Dataset(
        name="ingestion-hard-cases-v1",
        captured_at=captured_at,
        selection_notes="Purposive hard-case sample, not a production error-rate estimate. "
        "All labels await review. No historical prediction is ground truth.",
        cases=cases,
    )


def capture(selection: list[dict[str, Any]]) -> Dataset:
    # Import configuration only here: offline commands do not need DB credentials.
    from lotad.db.models import tasks, youtube_videos
    from lotad.db.session import get_engine

    engine = get_engine()
    try:
        with engine.connect().execution_options(isolation_level="REPEATABLE READ") as conn:
            conn.execute(sa.text("SET TRANSACTION READ ONLY"))
            conn.execute(sa.text("SET LOCAL statement_timeout = '60s'"))
            at = str(conn.execute(sa.text("SELECT now()")).scalar_one())
            rows = [
                dict(r)
                for r in conn.execute(
                    sa.select(tasks).where(tasks.c.id.in_([e["task_id"] for e in selection]))
                ).mappings()
            ]
            videos = [
                dict(r)
                for r in conn.execute(
                    sa.select(youtube_videos).where(
                        youtube_videos.c.id.in_([r["related_video_id"] for r in rows])
                    )
                ).mappings()
            ]
            conn.rollback()
        return from_rows(selection, rows, videos, at)
    finally:
        engine.dispose()


def catalog_candidate(raw: dict[str, Any], entity: Literal["song", "album"]) -> Candidate:
    names = raw.get("names") or []
    artists = raw.get("artists") or []
    return Candidate(
        id=raw["id"],
        entity_type=entity,
        name=raw["name"],
        aliases=list(
            dict.fromkeys(
                [n["value"] for n in names]
                + [n.strip() for n in (raw.get("additionalNames") or "").split(",") if n.strip()]
            )
        ),
        artist_names=list(
            dict.fromkeys(a.get("artist", {}).get("name") or a.get("name", "") for a in artists)
        ),
        artist_aliases=list(
            dict.fromkeys(
                n.strip()
                for a in artists
                for n in (a.get("artist", {}).get("additionalNames") or "").split(",")
                if n.strip()
            )
        ),
        artist_credits=[
            f"{a.get('name') or a.get('artist', {}).get('name')}: {a.get('roles')}" for a in artists
        ],
        album_names=[a["name"] for a in raw.get("albums", [])],
        duration_seconds=raw.get("lengthSeconds") or None,
        song_type=raw.get("songType"),
        track_ids=[t["song"]["id"] for t in raw.get("tracks", []) if t.get("song")],
    )


async def freeze(dataset: Dataset) -> Dataset:
    """Freeze archived candidates + a small, recorded, historical-title search.

    This measures fixed-pool decisions, NOT retrieval recall. Labels are never consulted.
    Rerunning this command intentionally creates a new snapshot; runs use that file only.
    """
    result = dataset.model_copy(deep=True)
    semaphore = asyncio.Semaphore(3)
    async with httpx.AsyncClient(base_url="https://touhoudb.com/api/", timeout=60) as client:

        async def get(path: str, params: dict[str, Any]) -> dict[str, Any]:
            async with semaphore:
                response = await client.get(path, params=params)
                response.raise_for_status()
                return response.json()

        async def one(case: Case) -> None:
            pool = {}
            provenance = []
            for key in case.historical.get("candidate_seeds", []):
                entity, value = key.split(":")
                fields = "Artists,Names,Tracks" if entity == "album" else "Artists,Albums,Names"
                raw = await get(f"{entity}s/{int(value)}", {"fields": fields})
                candidate = catalog_candidate(raw, entity)
                pool[candidate_key(candidate)] = candidate
                provenance.append(f"Archived candidate {key}; public detail fetched")
            for query in case.historical.get("candidate_queries", []):
                entity = query["entity"]
                if entity not in {"song", "album"}:
                    raise ValueError("Candidate query entity must be song or album")
                fields = "Artists,Names" if entity == "album" else "Artists,Albums,Names"
                raw = await get(
                    f"{entity}s",
                    {
                        "query": query["query"],
                        "nameMatchMode": "Auto",
                        "maxResults": 5,
                        "fields": fields,
                    },
                )
                for item in raw.get("items", []):
                    candidate = catalog_candidate(item, entity)
                    pool.setdefault(candidate_key(candidate), candidate)
                provenance.append(f"Public {entity} search, max 5: {query['query']}")
            case.candidates = sorted(pool.values(), key=candidate_key)
            case.candidates_frozen = True
            case.candidate_provenance = [*provenance, "Frozen " + datetime.now(UTC).isoformat()]

        await asyncio.gather(*(one(case) for case in result.cases))
    return result
