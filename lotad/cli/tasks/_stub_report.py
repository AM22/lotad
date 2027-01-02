"""Human-readable stub link outcomes shared by resolve and later task inspection."""

from __future__ import annotations

from typing import Any


def stub_link_lines(report: dict[str, Any]) -> list[str]:
    """Return plain text so supplied names cannot be interpreted as terminal markup."""
    links = report.get("links", [])
    originals = [link for link in links if link["entity_type"] == "original"]
    linked = sum(link["status"] == "linked" for link in originals)
    lines = [f"Originals: {linked}/{len(originals)} supplied names linked."]
    if (
        not originals
        and report.get("classification", {}).get("is_original_composition") is not True
    ):
        lines.append("! No original-song names supplied; no source links were created.")
    for link in links:
        label = link["entity_type"].capitalize()
        if link.get("role"):
            label += f" ({link['role'].lower()})"
        name = link["name"]
        if link["status"] == "not_found":
            lines.append(f"! {label} {name!r} not found — no association created.")
        elif link["status"] == "created":
            lines.append(
                f"+ {label} {name!r} not found — created local artist #{link['entity_id']}."
            )
        else:
            target = link.get("matched_name") or name
            lines.append(f"✓ {label} {name!r} → #{link['entity_id']} {target}")
    if linked < len(originals):
        lines.append("! Stub saved with missing original links; the unmatched names need review.")
    return lines
