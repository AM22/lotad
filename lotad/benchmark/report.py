"""Offline, regradable HTML/JSON/CSV reports and exportable matplotlib figures."""

from __future__ import annotations

import csv
import html
import json
import statistics
from collections import Counter, defaultdict
from importlib.resources import files
from pathlib import Path
from typing import Any

from lotad.benchmark.diagnostics import diagnose, explorer
from lotad.benchmark.matching import GRADER_VERSION, expected_action, grade
from lotad.benchmark.models import (
    Dataset,
    Decision,
    Extraction,
    SeverityWeights,
    digest,
    read_dataset,
)
from lotad.benchmark.runner import evidence_hash, write_json

STYLE = """body{font:16px system-ui;max-width:1180px;margin:40px auto;padding:0 24px;
color:#172033;background:#f8fafc}h1{font-size:32px}h2{font-size:21px}pre{white-space:pre-wrap;
overflow-wrap:anywhere;background:#eef2f6;padding:16px}article{background:white;padding:24px;
margin:20px 0;border:1px solid #dce3eb;border-radius:12px}table{border-collapse:collapse;
font-size:13px;width:100%}td,th{padding:9px;border-bottom:1px solid #dce3eb;text-align:left}
img{width:100%}small{color:#546276}a{color:#1262b4}.scroll{overflow:auto}
.flags{background:#fff1d6;padding:14px;border-left:4px solid #c27a00}
.badge{display:inline-block;padding:3px 9px;border-radius:12px;background:#e6edf6;margin:3px}
.controls{position:sticky;top:0;background:#f8fafc;padding:10px 0;border-bottom:1px solid #ddd}
input{padding:8px;min-width:240px}button{padding:8px;margin-left:8px;cursor:pointer}"""


def document(title: str, body: str) -> str:
    sorting = (
        files("lotad.benchmark").joinpath("templates", "sortable.js").read_text(encoding="utf-8")
    )
    return (
        f'<!doctype html><html lang="en"><meta charset="utf-8">'
        f'<meta name="viewport" content="width=device-width, initial-scale=1">'
        f"<title>{html.escape(title)}</title><style>{STYLE}</style><body>"
        f"<h1>{html.escape(title)}</h1>{body}<script>{sorting}</script></body></html>"
    )


def review(dataset: Dataset, output: Path) -> None:
    cards = []
    index = []
    for c in dataset.cases:
        labels = c.labels
        target = expected_action(c)
        retrieval_miss = labels.outcome == "match" and target == "review"
        pool_note = (
            " Correct catalog IDs are missing from the frozen pool." if retrieval_miss else ""
        )
        expected_ids = [key for group in labels.acceptable_matches or [] for key in group]
        matches = []
        for key in expected_ids:
            entity, value = key.split(":")
            path = "S" if entity == "song" else "Al"
            matches.append(
                f'<a href="https://touhoudb.com/{path}/{html.escape(value)}">{html.escape(key)}</a>'
            )
        flags = (
            (
                "<div class=flags><strong>Needs your review</strong><ul>"
                + "".join(f"<li>{html.escape(flag)}</li>" for flag in labels.review_flags)
                + "</ul></div>"
            )
            if labels.review_flags
            else ""
        )
        limits = (
            "<div class=flags><strong>Limits of the supplied input</strong><ul>"
            + "".join(f"<li>{html.escape(note)}</li>" for note in labels.input_limits)
            + "</ul></div>"
            if labels.input_limits
            else ""
        )
        reference = (
            "<details><summary>Reference facts — not extraction targets</summary><pre>"
            + html.escape(json.dumps(labels.reference_facts, ensure_ascii=False, indent=2))
            + "</pre></details>"
            if labels.reference_facts
            else ""
        )
        index.append(
            f'<tr><td><a href="#{html.escape(c.id)}">{html.escape(c.id)}</a></td>'
            f"<td>{html.escape(c.video.title)}</td><td>{labels.outcome or 'unlabeled'}</td>"
            f"<td>{labels.confidence}</td><td>{len(labels.review_flags)}</td>"
            f"<td>{'Missing' if retrieval_miss else '—'}</td></tr>"
        )
        candidates = (
            "\n".join(
                f"{x.entity_type}:{x.id} | {x.name} | "
                f"{'; '.join(x.artist_credits or x.artist_names)}"
                for x in c.candidates
            )
            or "Empty candidate pool"
        )
        cards.append(
            f'<article id="{html.escape(c.id)}" data-flagged="{bool(labels.review_flags)}">'
            f"<h2>{html.escape(c.id)} · "
            f"{html.escape(c.video.title)}</h2><p>{html.escape(c.selection_reason)}</p>"
            f'<p><a href="https://www.youtube.com/watch?v={html.escape(c.video.video_id)}">'
            f"YouTube</a> · {html.escape(', '.join(c.tags))}</p>"
            f"<small>Channel: {html.escape(c.video.channel_name or 'unknown')} · "
            f"{c.video.duration_seconds} seconds · historical confidence: "
            f"{html.escape(str(c.historical.get('match_confidence')))}</small>"
            f"<p><span class=badge>Expected outcome: {labels.outcome or 'unlabeled'}</span>"
            f"<span class=badge>Confidence: {labels.confidence}</span>"
            f"<span class=badge>Label status: {labels.status}</span></p>"
            f"<p>{html.escape(labels.rationale)}</p>"
            f"<p>Catalog IDs: {', '.join(matches) or 'None proposed'}. "
            f"Expected action with the current pool: <strong>{target or 'unlabeled'}</strong>."
            f"{pool_note}</p>"
            f"{flags}"
            f"{limits}{reference}"
            f"<details><summary>Supplied comments ({len(c.video.comments)})</summary>"
            f"<pre>{html.escape(chr(10).join(c.video.comments))}</pre></details>"
            "<details><summary>Source description</summary>"
            f"<pre>{html.escape(c.video.description)}</pre></details>"
            f"<details><summary>Frozen candidates ({len(c.candidates)})</summary>"
            f"<pre>{html.escape(candidates)}</pre></details>"
            "<details><summary>Verification evidence "
            f"({html.escape(labels.checked_at or 'not checked')})</summary>"
            "<ul>"
            + "".join(
                f'<li><a href="{html.escape(item, quote=True)}">{html.escape(item)}</a></li>'
                if item.startswith("https://")
                else f"<li>{html.escape(item)}</li>"
                for item in labels.evidence
            )
            + "</ul>"
            "<p>Saved catalog evidence keys: "
            f"{html.escape(', '.join(labels.verification_refs))}</p>"
            "</details>"
            f"<details><summary>Labels — {c.labels.status}</summary>"
            f"<pre>{html.escape(c.labels.model_dump_json(indent=2))}</pre></details></article>"
        )
    output.parent.mkdir(parents=True, exist_ok=True)
    outcomes = Counter(c.labels.outcome or "unlabeled" for c in dataset.cases)
    flagged = sum(bool(c.labels.review_flags) for c in dataset.cases)
    reviewed = sum(c.labels.status == "reviewed" for c in dataset.cases)
    missing = sum(
        c.labels.outcome == "match" and expected_action(c) == "review" for c in dataset.cases
    )
    controls = """<div class=controls><input id=filter placeholder="Search cases…"
      aria-label="Search cases"><button id=flag-toggle>Show only flagged cases</button></div>
      <script>let flaggedOnly=false;
      function filterCases(){const q=document.getElementById('filter').value.toLowerCase();
      document.querySelectorAll('article').forEach(c=>{c.hidden=
      (flaggedOnly&&c.dataset.flagged!=='True')||!c.textContent.toLowerCase().includes(q);});}
      document.getElementById('filter').addEventListener('input',filterCases);
      document.getElementById('flag-toggle').addEventListener('click',function(){
      flaggedOnly=!flaggedOnly;
      this.textContent=flaggedOnly?'Show all cases':'Show only flagged cases';
      filterCases();});</script>"""
    output.write_text(
        document(
            "Ingestion benchmark · case review",
            f"<p>{len(dataset.cases)} selections. {html.escape(dataset.selection_notes)}</p>"
            f"<p>{html.escape(str(dict(outcomes)))} · {flagged} flagged cases · "
            f"{reviewed} reviewed · "
            f"{missing} catalog matches missing from the frozen pool.</p>"
            "<p>Review source evidence and candidate IDs, then edit labels in the dataset JSON. "
            "Clear resolved review flags, record your reviewer identity "
            "and set status to reviewed. "
            "Only reviewed labels are scored. Not-found searches are dated and bounded; "
            "historical predictions are not answers.</p>"
            "<details><summary>Case index</summary><table><thead><tr><th>Case</th><th>Title</th>"
            "<th>Outcome</th><th>Confidence</th><th>Flags</th><th>Pool coverage</th>"
            "</tr></thead><tbody>"
            + "".join(index)
            + "</tbody></table></details>"
            + controls
            + "".join(cards),
        ),
        encoding="utf-8",
    )


def mean(values: list[float]) -> float | None:
    return statistics.mean(values) if values else None


def cache_summary(calls: list[dict[str, Any]]) -> dict[str, Any]:
    """Separate token reuse from request hit rate and preserve unknown usage."""
    known = [c["usage"] for c in calls if c.get("usage")]
    uncached = sum(u.get("input_tokens", 0) for u in known)
    reads = sum(u.get("cache_read_tokens", 0) for u in known)
    writes = sum(u.get("cache_write_tokens", 0) for u in known)
    total = uncached + reads + writes
    return {
        "calls": len(calls),
        "calls_with_usage": len(known),
        "calls_with_cache_reads": sum(u.get("cache_read_tokens", 0) > 0 for u in known),
        "input_tokens": total,
        "uncached_input_tokens": uncached,
        "cache_read_tokens": reads,
        "cache_write_tokens": writes,
        "cache_read_fraction": reads / total if total else None,
    }


def summarize(rows: list[dict[str, Any]], calls: dict[str, Any]) -> list[dict[str, Any]]:
    groups = defaultdict(list)
    for row in rows:
        groups[row["variant"]].append(row)
    summaries = []
    for variant, group in sorted(groups.items()):
        graded = [r["grade"] for r in group if r["grade"].get("graded")]
        annotated = [g for g in graded if g["match_correct"] is not None]
        accepted = [g for g in graded if g["accepted"]]
        usages = [calls[key].get("usage", {}) for r in group for key in r["call_keys"]]
        stage_calls: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for row in group:
            for key in row["call_keys"]:
                call = calls[key]
                stage_calls[call.get("stage") or "unknown"].append(call)
        input_tokens = sum(
            u.get("input_tokens", 0)
            + u.get("cache_read_tokens", 0)
            + u.get("cache_write_tokens", 0)
            for u in usages
        )
        correct_accepts = sum(not g["false_accept"] for g in accepted)
        field_names = sorted({field for g in graded for field in g["fields"]})
        diagnostic_counts = Counter(
            category for r in group for category in r.get("diagnostics", {}).get("categories", [])
        )
        breakdown = {}
        for outcome in ["match", "stub", "review", "exclude"]:
            subset = [g for g in graded if g["catalog_outcome"] == outcome]
            breakdown[outcome] = {
                "cases": len(subset),
                "outcome_accuracy": mean([int(g["outcome_correct"]) for g in subset]),
                "mean_severity_penalty": mean([g["severity_penalty"] for g in subset]),
                "retrieval_misses": sum(g["retrieval_miss"] for g in subset),
            }
        summaries.append(
            {
                "variant": variant,
                "cases": len(group),
                "reviewed": len(graded),
                "match_annotated": len(annotated),
                "accepted_annotated": len(accepted),
                "match_accuracy": mean([int(g["match_correct"]) for g in annotated]),
                "accept_precision": mean([int(not g["false_accept"]) for g in accepted]),
                "correct_autoaccept_rate": correct_accepts / len(graded) if graded else None,
                "outcome_accuracy": mean([int(g["outcome_correct"]) for g in graded]),
                "decision_accuracy": mean([int(g["decision_correct"]) for g in graded]),
                "mean_severity_penalty": mean([g["severity_penalty"] for g in graded]),
                "total_severity_penalty": (
                    sum(g["severity_penalty"] for g in graded) if graded else None
                ),
                "severity_counts": {
                    category: sum(g["severity_category"] == category for g in graded)
                    for category in ["correct", *SeverityWeights.model_fields]
                },
                "outcome_breakdown": breakdown,
                "false_accepts": sum(g["false_accept"] for g in graded),
                "version_mismatches": sum(g["version_mismatch"] for g in graded),
                "false_stubs": sum(g["false_stub"] for g in graded),
                "unnecessary_reviews": sum(g["unnecessary_review"] for g in graded),
                "missed_matches": sum(g["missed_match"] for g in graded),
                "retrieval_misses": sum(g["retrieval_miss"] for g in graded),
                "stub_metadata_accuracy": mean(
                    [
                        int(g["stub_metadata_correct"])
                        for g in graded
                        if g["stub_metadata_correct"] is not None
                    ]
                ),
                "field_accuracy": mean([int(v) for g in graded for v in g["fields"].values()]),
                "field_accuracy_by_name": {
                    field: {
                        "correct": sum(g["fields"].get(field, False) for g in graded),
                        "annotated": sum(field in g["fields"] for g in graded),
                    }
                    for field in field_names
                },
                "diagnostic_counts": dict(diagnostic_counts),
                "failures": sum(r["status"] != "ok" for r in group),
                "uncertain_billing_calls": sum(
                    bool(calls[k].get("billing_unknown") or calls[k]["status"] == "in_flight")
                    for r in group
                    for k in r["call_keys"]
                ),
                "truncated_calls": sum(
                    calls[k]["status"] == "truncated" for r in group for k in r["call_keys"]
                ),
                "scenario_cost_usd": sum(r["cost_usd"] for r in group),
                "mean_cost_usd": statistics.mean(r["cost_usd"] for r in group),
                "mean_seconds": statistics.mean(r["elapsed_seconds"] for r in group),
                "mean_input_tokens": input_tokens / len(group),
                "mean_output_tokens": sum(u.get("output_tokens", 0) for u in usages) / len(group),
                "cache_read_fraction": (
                    sum(u.get("cache_read_tokens", 0) for u in usages) / input_tokens
                    if input_tokens
                    else 0
                ),
                "cache_by_stage": {
                    stage: cache_summary(found) for stage, found in sorted(stage_calls.items())
                },
            }
        )
    return summaries


def figures(summaries: list[dict[str, Any]], output: Path, synthetic: bool = False) -> list[str]:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    if not summaries:
        return []
    names = []
    labels = [s["variant"] for s in summaries]
    for metric, title, name in [
        ("mean_cost_usd", "Observed scenario cost per video (USD)", "cost"),
        ("mean_output_tokens", "Billed output tokens per video (all stages)", "tokens"),
        ("mean_seconds", "Observed request latency per video (seconds)", "latency"),
    ]:
        fig, ax = plt.subplots(figsize=(13, max(3, len(summaries) * 0.4)))
        ax.barh(labels, [s[metric] for s in summaries], color="#347cba")
        ax.invert_yaxis()
        ax.set_title(("ILLUSTRATIVE DATA · " if synthetic else "") + title)
        ax.grid(axis="x", alpha=0.2)
        fig.tight_layout()
        for ext in ["svg", "png"]:
            fig.savefig(output / f"{name}.{ext}", dpi=160)
        plt.close(fig)
        names.append(name + ".svg")
    scored = [s for s in summaries if s["outcome_accuracy"] is not None]
    for metric, scale, title, ylabel, name in [
        (
            "outcome_accuracy",
            100,
            "Cost vs. outcome correctness (including stub metadata)",
            "Reviewed outcome accuracy (%) — higher is better",
            "cost-quality",
        ),
        (
            "mean_severity_penalty",
            1,
            "Cost vs. severity penalty (one penalty per reviewed case)",
            "Mean severity penalty — lower is better",
            "cost-severity",
        ),
    ]:
        if not scored:
            break
        fig, ax = plt.subplots(figsize=(12, 7))
        for s in scored:
            ax.scatter(s["mean_cost_usd"], s[metric] * scale)
            ax.annotate(
                s["variant"],
                (s["mean_cost_usd"], s[metric] * scale),
                fontsize=7,
                xytext=(4, 4),
                textcoords="offset points",
            )
        ax.set(
            xlabel="Scenario USD / video",
            ylabel=ylabel,
            title=("ILLUSTRATIVE DATA · " if synthetic else "") + title,
        )
        if metric == "outcome_accuracy":
            ax.set_ylim(-3, 106)
        else:
            ax.set_ylim(bottom=0)
        ax.grid(alpha=0.2)
        fig.tight_layout()
        for ext in ["svg", "png"]:
            fig.savefig(output / f"{name}.{ext}", dpi=160)
        plt.close(fig)
        names.append(name + ".svg")
    return names


def report(
    directory: Path,
    output: Path,
    dataset: Dataset | None = None,
    *,
    weights: SeverityWeights | None = None,
    compare_directories: list[Path] | None = None,
) -> dict[str, Any]:
    weights = weights or SeverityWeights()
    dataset = dataset or read_dataset(directory / "dataset.json")
    directories = [directory, *(compare_directories or [])]
    if len({d.resolve() for d in directories}) != len(directories):
        raise ValueError("Do not compare a run with itself")
    manifests = [json.loads((d / "manifest.json").read_text()) for d in directories]
    if any(evidence_hash(dataset) != m["evidence_hash"] for m in manifests):
        raise ValueError(
            "Regrading/comparison may change labels, not source evidence or candidates"
        )
    if len({bool(m.get("synthetic")) for m in manifests}) > 1:
        raise ValueError("Synthetic previews cannot be mixed with real experiment results")
    manifest = manifests[0]
    rows: list[dict[str, Any]] = []
    calls = {}
    for i, path in enumerate(directories):
        prefix = f"{i + 1}:{path.name} / " if len(directories) > 1 else ""
        found = (
            json.loads((path / "results.json").read_text())
            if (path / "results.json").exists()
            else []
        )
        for row in found:
            row["variant"] = prefix + row["variant"]
            row["call_keys"] = [prefix + key for key in row["call_keys"]]
        rows.extend(found)
        calls.update(
            {prefix + p.stem: json.loads(p.read_text()) for p in (path / "calls").glob("*.json")}
        )
    if len(directories) > 1:
        manifest = {
            "evidence_hash": evidence_hash(dataset),
            "synthetic": manifest.get("synthetic", False),
            "variants": [v for m in manifests for v in m["variants"]],
            "comparison_runs": [
                {"name": f"{i + 1}:{path.name}", "manifest": saved}
                for i, (path, saved) in enumerate(zip(directories, manifests, strict=True))
            ],
        }
    cases = {c.id: c for c in dataset.cases}
    for r in rows:
        r["grade"] = grade(
            cases[r["case_id"]],
            Extraction.model_validate(r["extraction"]) if r["extraction"] else None,
            Decision.model_validate(r["decision"]) if r["decision"] else None,
            weights=weights,
        )
        r["diagnostics"] = diagnose(cases[r["case_id"]], r)
    summary = summarize(rows, calls)
    for row in summary:
        row["severity_weights"] = weights.model_dump()
    result = {
        "synthetic": bool(manifest.get("synthetic")),
        "grader_version": GRADER_VERSION,
        "severity_weights": weights.model_dump(),
        "severity_weights_hash": digest(weights),
        "label_hash": digest({c.id: c.labels.model_dump() for c in dataset.cases}),
        "variants": summary,
        "physical_calls": len(calls),
        "physical_charged_or_reserved_usd": sum(
            c.get("charged_or_reserved_usd", c.get("reserved_usd", 0)) for c in calls.values()
        ),
        "evidence_hash": manifest["evidence_hash"],
    }
    output.mkdir(parents=True, exist_ok=True)
    write_json(output / "summary.json", result)
    write_json(output / "graded-results.json", rows)
    explorer(dataset, rows, calls, result, manifest, output / "explorer.html")
    with (output / "summary.csv").open("w", newline="") as f:
        if summary:
            writer = csv.DictWriter(f, fieldnames=list(summary[0]))
            writer.writeheader()
            writer.writerows(
                {k: json.dumps(v) if isinstance(v, dict) else v for k, v in row.items()}
                for row in summary
            )
    images = (
        figures(summary, output, result["synthetic"])
        if any(r["status"] == "ok" for r in rows)
        else []
    )
    headers = [
        "variant",
        "cases",
        "reviewed",
        "outcome_accuracy",
        "mean_severity_penalty",
        "accept_precision",
        "false_accepts",
        "version_mismatches",
        "false_stubs",
        "retrieval_misses",
        "failures",
        "mean_cost_usd",
        "cache_read_fraction",
    ]
    table = (
        '<div class="scroll"><table><thead><tr>'
        + "".join(f"<th>{h}</th>" for h in headers)
        + "</tr></thead><tbody>"
    )
    for row in summary:
        table += (
            "<tr>"
            + "".join(
                f'<td data-sort-value="{html.escape(json.dumps(row[h]), quote=True)}">'
                + html.escape(
                    "—"
                    if row[h] is None
                    else f"{row[h]:.4f}"
                    if isinstance(row[h], float)
                    else str(row[h])
                )
                + "</td>"
                for h in headers
            )
            + "</tr>"
        )
    table += "</tbody></table></div>"
    incomplete = len(rows) != len(manifest["variants"]) * len(cases)
    body = (
        (
            "<p class=flags><strong>ILLUSTRATIVE DATA: fabricated outputs, usage, costs and "
            "model rankings. No model calls were made.</strong></p>"
            if result["synthetic"]
            else ""
        )
        + '<p><a href="explorer.html">Open interactive failure explorer '
        "and paired comparison</a></p>"
        + (
            "<p><strong>Partial run: do not rank configurations "
            "with unequal case coverage.</strong></p>"
            if incomplete
            else ""
        )
        + f"<p>{len(cases)} source cases · {len(calls)} physical requests · "
        f"${result['physical_charged_or_reserved_usd']:.4f} charged or conservatively reserved.</p>"
        "<p>Only reviewed labels are scored. This deliberately difficult sample does not estimate "
        "production error rates. Compare configurations on the same completed cases; "
        "small differences "
        "need more examples or repeated trials. Inspect false accepts before choosing a model.</p>"
        "<p>Outcome accuracy distinguishes match, stub, review and exclude. Stub correctness "
        "also requires usable, correctly extracted metadata. A verified catalog match missing "
        "from the frozen pool requires review and is counted as a retrieval miss, separately "
        "from model match recall. Match accuracy covers only cases with an available correct "
        "candidate; false matches and false stubs are counted across all reviewed cases.</p>"
        "<p><code>retrieval_misses</code> is a property of the frozen inputs, not a model error "
        "count. Configurations completing the same cases have the same value. Candidates came "
        "from archived results and limited historical-title searches; verified matches were "
        "not deliberately removed.</p>"
        "<p>Explicitly annotated related-version selections remain strict false matches, "
        "but valid selections of those IDs receive the smaller version_mismatch penalty. "
        "This allowance never applies to unrelated recordings, invented IDs "
        "or invalid decisions.</p>"
        "<p>Mean severity penalty is total penalty divided by reviewed cases, including failed "
        "calls; lower is better. Each case receives one penalty, with zero for correct outcomes. "
        "Stub proposals with incorrect required metadata receive the false-stub penalty. "
        "Parseable harmful decisions retain their action penalty even if validation rejects "
        "them. Calls without a usable decision receive the failure penalty. Unattempted "
        "cases and provisional labels are unscored; compare identical case coverage.</p>"
        f"<p>Severity weights: <code>{html.escape(json.dumps(weights.model_dump()))}</code>.</p>"
        "<p>Scenario costs and latencies include shared extraction in both arms; summing them "
        "overstates physical experiment spend. Cache hits and initial writes are observed. "
        "Cost charts exclude charges that the provider did not report; uncertain billing "
        "is counted in the JSON/CSV and conservatively reserved in physical spend. "
        "Latency includes provider caching and network effects. Candidate retrieval is frozen, "
        "and the rules comparator is not the complete production ingestion pipeline.</p>"
        "<p><code>cache_read_fraction</code> means cached input tokens / all input tokens, "
        "including writes. It is not the fraction of requests with a cache hit. "
        '<a href="explorer.html#cache-panel">Inspect extraction and feedback separately</a>; '
        "their token totals and calls with reads are also in <code>cache_by_stage</code> "
        "in JSON/CSV. Zero reuse alone does not establish a configuration bug.</p>"
        + table
        + "".join(f'<img src="{name}" alt="{name}">' for name in images)
    )
    (output / "index.html").write_text(
        document("Ingestion benchmark · results", body), encoding="utf-8"
    )
    return result
