"""Read-only catalog evidence for human label review, never model prompt input."""

from __future__ import annotations

import asyncio
import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx

from lotad.benchmark.models import Case, Dataset, digest
from lotad.benchmark.runner import write_json

BASE = "https://touhoudb.com/api/"


def compact(raw: dict[str, Any]) -> dict[str, Any]:
    """Retain identification evidence, including version links and recording URLs."""
    return {
        "id": raw.get("id"),
        "name": raw.get("name"),
        "names": [n["value"] for n in raw.get("names", [])],
        "type": raw.get("songType") or raw.get("discType") or raw.get("artistType"),
        "length": raw.get("lengthSeconds"),
        "originalVersionId": raw.get("originalVersionId"),
        "artists": [
            {
                "id": (a.get("artist") or {}).get("id"),
                "name": a.get("name") or (a.get("artist") or {}).get("name"),
                "roles": a.get("roles"),
                "aliases": (a.get("artist") or {}).get("additionalNames"),
            }
            for a in raw.get("artists", [])
        ],
        "albums": [{"id": a["id"], "name": a["name"]} for a in raw.get("albums", [])],
        "pvs": [
            {"service": p.get("service"), "id": p.get("pvId"), "type": p.get("pvType")}
            for p in raw.get("pvs", [])
        ],
        "tracks": [
            {
                "number": t.get("trackNumber"),
                "disc": t.get("discNumber"),
                "id": (t.get("song") or {}).get("id"),
                "name": (t.get("song") or {}).get("name"),
                "length": (t.get("song") or {}).get("lengthSeconds"),
            }
            for t in raw.get("tracks", [])
        ],
    }


async def collect(
    dataset: Dataset, queries: dict[str, list[dict[str, Any]]], output: Path
) -> dict[str, Any]:
    """Record bounded searches and current details; leave frozen inputs untouched.

    Re-running resumes recorded GETs. Use a new output path for a fresh date.
    Empty or truncated searches are evidence of search limits, not catalog absence.
    """
    import json

    result: dict[str, Any] = (
        json.loads(output.read_text())
        if output.exists()
        else {"started_at": datetime.now(UTC).isoformat(), "requests": {}, "cases": {}}
    )
    semaphore = asyncio.Semaphore(3)
    in_flight: dict[str, asyncio.Task[str]] = {}
    async with httpx.AsyncClient(base_url=BASE, timeout=60) as client:

        async def fetch(path: str, params: dict[str, Any]) -> str:
            if not re.fullmatch(r"(?:songs|albums|artists)(?:/(?:\d+|byPv))?", path):
                raise ValueError("Only public catalog GET endpoints are allowed")
            key = digest([path, params])[:20]
            if key in result["requests"]:
                return key
            if key in in_flight:
                return await in_flight[key]

            async def request() -> str:
                async with semaphore:
                    response = await client.get(path, params=params)
                entry: dict[str, Any] = {
                    "url": str(response.url),
                    "checked_at": datetime.now(UTC).isoformat(),
                    "status": response.status_code,
                    "items": [],
                    "total_count": None,
                    "truncated": False,
                }
                if response.status_code == 200:
                    raw = response.json()
                    items = (
                        raw.get("items", [])
                        if isinstance(raw, dict) and "items" in raw
                        else ([raw] if raw else [])
                    )
                    entry["items"] = [compact(item) for item in items]
                    total = raw.get("totalCount") if isinstance(raw, dict) else None
                    entry["total_count"] = total
                    entry["truncated"] = total is not None and total > len(items)
                result["requests"][key] = entry
                write_json(output, result)
                return key

            in_flight[key] = asyncio.create_task(request())
            return await in_flight[key]

        async def one(case: Case) -> None:
            requests = []
            fields = "Artists,Albums,Names,PVs"
            requests.append(
                await fetch(
                    "songs/byPv",
                    {"pvService": "Youtube", "pvId": case.video.video_id, "fields": fields},
                )
            )
            for nico in sorted(
                set(re.findall(r"nicovideo[^\s]*?/(sm\d+)", case.video.description))
            ):
                requests.append(
                    await fetch(
                        "songs/byPv", {"pvService": "NicoNicoDouga", "pvId": nico, "fields": fields}
                    )
                )
            for candidate in case.candidates:
                optional = fields if candidate.entity_type == "song" else "Artists,Names,Tracks"
                requests.append(
                    await fetch(f"{candidate.entity_type}s/{candidate.id}", {"fields": optional})
                )
            for query in queries.get(case.id, []):
                entity = query.get("entity", "songs")
                if "id" in query:
                    requests.append(
                        await fetch(
                            f"{entity}/{int(query['id'])}",
                            {"fields": "Artists,Names,Tracks" if entity == "albums" else fields},
                        )
                    )
                    continue
                if "pv_id" in query:
                    requests.append(
                        await fetch(
                            "songs/byPv",
                            {
                                "pvService": query["service"],
                                "pvId": query["pv_id"],
                                "fields": fields,
                            },
                        )
                    )
                    continue
                optional = (
                    "Artists,Names"
                    if entity == "albums"
                    else "Names"
                    if entity == "artists"
                    else fields
                )
                params = {
                    "query": query["query"],
                    "nameMatchMode": query.get("mode", "Auto"),
                    "maxResults": 100,
                    "getTotalCount": "true",
                    "fields": optional,
                    **query.get("params", {}),
                }
                requests.append(await fetch(entity, params))
            result["cases"][case.id] = list(dict.fromkeys(requests))
            write_json(output, result)
            print(f"Verified GET evidence: {case.id} ({len(requests)} requests)", flush=True)

        await asyncio.gather(*(one(case) for case in dataset.cases))
    result["completed_at"] = datetime.now(UTC).isoformat()
    write_json(output, result)
    return result
