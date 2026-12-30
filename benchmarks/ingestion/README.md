# Ingestion model benchmark

A frozen experiment for extracting YouTube metadata and choosing whether to
match a catalog recording, propose a stub, request review, or exclude content.
It is independent of production ingestion: model runs cannot create songs,
resolve tasks, or write to the database.

## Components

| Component | Responsibility |
|---|---|
| `models.py`, `matching.py` | Provider-independent contracts, fixed-pool rules, reviewed labels and deterministic grading |
| `providers.py`, `prompting.py`, `prompts/` | Provider controls, structured output, caching, usage and source-only prompts |
| `runner.py` | Shared extraction, budgets, immutable manifests and resumable request journals |
| `capture.py`, `verification.py`, `context.py` | Read-only evidence capture, public catalog verification and separate comments conditions |
| `report.py`, `diagnostics.py`, `templates/` | Offline regrading, paired comparisons, failure inspection and exportable charts |
| `demo.py` | Explicitly synthetic, offline report preview |

The extraction/decision contracts, OpenAI request builder, simplified prompt and
feedback prompt are shared with production under `lotad/agents/metadata_*.py`
and `lotad/agents/prompts/`. The corrected legacy prompt remains benchmark-only.
Benchmark implementation hashes include the shared modules. Live production
retrieval supplies current catalog candidates; benchmark runs still use their
saved pools and cannot write to the database.

## Reviewed corpus

`cases.json` contains 44 cases reviewed by the user, with 29 catalog-match
outcomes, six stub proposals, eight review outcomes and one preview exclusion in
the description-only condition. All originated as ingestion-failure tasks; 37
were open, six resolved and one dismissed when captured. Historical task status,
predictions and resolved links
are context rather than ground truth.

The initial 40 cases came from the December 5, 2026 read-only snapshot; three
additional cases cover clear catalog matches obscured by metadata differences.
Task #16848 was added from a separate December 28, 2026 read-only snapshot as a
confirmed XFD. The original 43 inputs remain unchanged; adding a case changes
the corpus evidence hash and requires a new run directory. The comments
supplement is bound to this expanded corpus.
The final review is recorded in `review-notes.md`. It covers translated and
numbered titles, artist-role confusion, covers, remasters, vocal/instrumental
versions, original compositions, albums, EPs and medleys.

The corpus includes 116 frozen candidates. Twenty-nine pools are nonempty and
15 are empty; 11 correct catalog matches are absent from their pools. Three
unavailable uploads use archived titles/descriptions. These inputs test
extraction and fixed-pool matching, not complete production retrieval recall.
No label, selection rationale, review note or historical prediction enters a
model request.

`catalog-evidence.json` preserves 262 public TouhouDB GET responses with dates,
URLs, statuses, result counts, truncation and compact identification evidence.
`verification-queries.json` records the corresponding searches. Further review
checks are in `review-catalog-evidence.json`. Bounded not-found searches do not
prove permanent catalog absence. Capture uses a PostgreSQL repeatable-read,
read-only transaction and rolls back; catalog verification uses public GETs.

Task #16848, AIR WINDOW's *Bullet of Darkness*, is a confirmed XFD: both the
stored title and description explicitly identify a crossfade demo. Its expected
classification is `preview`, with outcome `exclude`. Prior LLM enrichment is not
required; the benchmark extracts metadata afresh. Its empty candidate pool does
not assert catalog absence, and no catalog search is required for this exclusion.
One positive enables an exclusion check but cannot establish broad exclusion
recall. #2157 remains a review case: spoken promotion followed by one song, whose
identity is not in the text.

## Experiment matrix

| Model | Effort | Thinking | Variants |
|---|---|---|---:|
| Sonnet 4.6 baseline | high | disabled | 4 |
| Sonnet 5.5 | low, medium | between_tools; no tools in either request | 8 |
| Haiku 5.5 | low, medium | disabled | 8 |
| GPT-6 Luna | none | disabled | 4 |

Each setting crosses corrected-legacy/simplified prompts and rules/feedback
matching. The 24 variants produce 1,056 case results, with at most 528 extraction
and 528 feedback calls. Rules and feedback share each extraction result;
feedback receives the same frozen pool and may reject the proposed identity.

The legacy prompt derives from production at commit
`da097391bdd3c86243f9eb54189fea401e4f4cab`, with corrections for source-theme versus
recording boundaries, previews, originals and unsupported translations.
The original simplified prompt is preserved unchanged as `simplified_old`.
`simplified` now contains the revised extraction guidance described below. The
baseline is a controlled rerun; archived predictions lack comparable model,
usage and stop-reason metadata.

`matrix.json` records model IDs, supported controls, rates and their verification
date. Thinking-off for Luna requires effort `none`. Sonnet 5.5 uses
`between_tools` instead of `disabled`; these requests have no tool loop.
The rules comparator (`fixed-pool-v2`) uses title/circle/album/duration similarity,
omits unknown dimensions, and requires score ≥ .8 and margin ≥ .08. It never
proposes stubs, so its conservative stub recall is zero. It is an explicit
comparison policy rather than a copy of production ingestion.

### Simplified prompt comparison

`matrix-simplified-comparison.json` keeps the same model IDs, efforts, thinking
controls, versioned prices, token cap and caching settings. It crosses only
`simplified_old` and `simplified` with both rules and feedback: 24 variants, with
each extraction reused by its two matching arms. The original `matrix.json`
continues to select corrected legacy and the current simplified prompt.

The old condition uses the original extraction and feedback text unchanged.
The revised extraction distinguishes complete releases (including EPs), album
subsets, continuous medleys and previews; grounds music credits in authorship
evidence; separates aliases and affiliations without blanket punctuation
stripping; and checks consistency between titles, roles and classification.

The revised feedback condition appends `simplified_feedback.txt` to the shared
`feedback.txt`. This weighs possible typos or copied/mislabeled credits across
fields against genuinely different identities, using corroborating candidate
evidence. Missing catalog detail is unknown rather than a contradiction. Extraction
uses only supplied video evidence; an upload presented as a whole album/EP does
not need external tracklist verification to qualify as `full_album`. The addendum
is part of the revised prompt condition, not a third matrix prompt. Feedback still
returns only a decision: no metadata repair, extra retrieval or additional model calls.
The rules comparison isolates extraction-prompt effects; the feedback comparison
tests the combined extraction and matching instructions, not either change alone.

Manifests hash both extraction prompts and the effective feedback text per
condition. Revised prompts require a fresh run directory; saved results remain
available for offline reporting. Source evidence, candidate pools, labels and
scoring are unchanged. These hypotheses came from reviewing this corpus, so a
score improvement here needs confirmation on fresh held-out examples.

### Luna refinement against the current winner

`simplified_v2.txt` and `simplified_v2_feedback.txt` freeze the winning prompt
condition at commit `b979524`, including the exact effective feedback instructions.
This is a different control from `simplified_old`, which preserves the original
experiment's shorter prompt. `simplified` remains the name of the current revision.

The new revision retains supported release-level album/circle credits when the
individual track is unknown. Its matching addendum defines a stub as a local entry
for this recording, including arrangements of cataloged sources, while retaining
review for missing required evidence or apparent retrieval misses. It distinguishes
evidence-backed identity conflicts from merely hypothetical versions. Originality
requirements, uploader-attribution rules, decision-only feedback and grading remain
unchanged. The fixed rules comparator is also unchanged; it can match a source
recording on title/duration without checking the extracted arranger.

`matrix-luna-refinement.json` selects only Luna at effort `none`, with the same
provider settings, and compares `simplified_v2` against `simplified` using both
rules and feedback. A fresh paired run has four configurations. Reusing the
completed winner and running only the revised prompt needs two configurations:
44 extraction and up to 44 feedback calls for the full 44-case corpus. Saved
results still call the winner `simplified`; combined reports distinguish runs by
directory prefix. Effective prompt hashes identify the actual revision.

## Ground truth and grading

Each case's `labels` is its answer key. New cases start provisional; reviewed
labels require a reviewer, evidence, an outcome and cleared review flags.
A reviewed outcome can deliberately require manual review because evidence is
insufficient. `reference_facts` preserves reviewer-known information unavailable
in the input; `input_limits` explains what is ungraded or unknown. Neither is a
model input or an extraction target.

| Outcome | Requirement |
|---|---|
| `match` | Correct recording/version IDs, with composites in recording order |
| `stub` | Identifiable single recording with correct title, creator and source/originality metadata |
| `review` | Ambiguous or insufficient evidence, or an unavailable correct candidate |
| `exclude` | Confirmed preview or explicitly excluded content |

`acceptable_matches` records catalog truth independently of the pool. When no
complete correct alternative is available, the experiment expects review and
records a retrieval miss, excluding that case from available-candidate match
recall. Non-match outcomes use `[[]]` with an explicit outcome.

Each annotated extraction field has alternatives over complete expected values.
Comparison normalizes Unicode, case and whitespace. Credits are unordered;
recordings are ordered. Track targets grade only annotated properties, such as
title and timestamp. The two confirmed composites have seven (#312) and 26
(#998) recordings. #6328's 23 sections are not 23 recording targets; negative
source checks reject transition labels promoted to additional original themes.

`stub_fields` identifies required metadata for a correct usable stub proposal.
An action alone is insufficient. This harness does not create stubs or test live
LOTAD artist-ID linking. Album/component stub creation and post-match source
chain enrichment are outside its current scope.

Strict outcome accuracy and metadata accuracy remain separate. Severity assigns
one penalty per reviewed case, without double-counting overlapping diagnostics:

| Category | Default penalty |
|---|---:|
| Correct outcome | 0 |
| Unnecessary review | 1 |
| Failure without a usable decision | 1 |
| Explicitly reviewed related-version mismatch | 2 |
| False stub or incorrect required stub metadata | 2 |
| Mistaken exclusion | 5 |
| False match | 10 |

False-stub proposals require manual acceptance in production, so their penalty
reflects extra review/correction effort rather than automatic database insertion.
Mistaken exclusion means incorrectly recommending that a video be skipped
instead of matched, proposed as a stub, or reviewed; its penalty remains 5.
Production exclusion recommendations also require manual handling.

`severity-weights.json` contains configurable positive, finite weights. For #5992,
selecting the older song:159147 remains a strict false match but receives the
related-version penalty. Other recordings and invalid/out-of-pool selections
never inherit this allowance. Weights are relative costs, not measured cleanup
times or probabilities. Reports retain weights, label hashes and grader version
(`outcomes-v5`); the corpus is schema version 3.

## Comments and evidence conditions

The base inputs contain no comments. `comment-supplement.json` preserves the four
comments supplied by the user for #3702 and #5051, with provenance and separate
label targets. The supplement is bound to the base evidence hash and cannot
silently modify its description or candidates.

With comments, #5051 has enough source attribution for an arrangement stub using
Legend of Kage. #3702 gains source-theme targets within one medley but still lacks
reliable creator attribution and expects review. Approximate section timestamps
are not exact recording-boundary targets.

This is a curated information comparison, not a reproduction of production's
adaptive comment requests, API relevance ordering, extra-call cost or latency.
Those are distinct future experiments. Different evidence conditions cannot be
silently pooled in a same-input comparison.

## Execution and reporting guarantees

The runner journals before sending, reserves conservative cost before each
request and checks immutable source/candidate/prompt/config hashes. Uncertain
billing retains its reservation and stops the run. Explicit retry is limited to
saved rate-limit rejections; uncertain paid requests are not automatically sent
again. Provider truncation is failure even when visible JSON happens to parse.

The cap is 4,096 output tokens. Retained production history lacks raw responses,
usage and stop reasons, so it does not establish whether the old 2,048-token cap
caused truncation. Usage accounts separately for uncached input, cache reads,
cache writes and billed output; reasoning is not charged twice. Caching is
configured before trials but hits must be measured. Shared scenario costs are
not additive physical experiment spend.

`cache_read_fraction` is the share of input tokens read from cache, including
uncached and cache-write tokens in the denominator. It is not a request hit rate.
`cache_by_stage` separates extraction and feedback token totals, calls with reads,
and calls with known usage. Inspect these before changing a cache configuration;
a short reusable prefix can have no hits even when caching is enabled.

The offline report includes rankings, cost/quality/severity charts, field-level
scores, failure-pattern filters and a classification-confusion table. Paired
comparisons show outcome improvements/regressions and metadata changes on
shared graded cases. Different saved runs retain separate physical-call costs,
even when request hashes match. Unequal coverage is explicitly identified.

The explorer starts with a case list across all configurations. Selecting a case
shows every configuration side by side, with expected/observed fields, IDs, public
notes and individual saved requests/settings/usage/status. Its case export contains
all available configuration results. A/B comparisons remain a secondary view.
Error-pattern buttons filter the adjacent list with a visible status and clear
control. Catalog truth and the action possible with the frozen pool are labeled
separately; `retrieval_misses` counts fixed dataset coverage, not model mistakes.
Source inputs, frozen candidates and retrieval provenance remain inspectable.
Provider thinking content and authorization headers are excluded. Error patterns
are observable differences; the model's stated reason suggests a hypothesis
rather than proving causality. Prompt revisions still need regression checks and
fresh held-out cases before a production choice.

Synthetic previews are clearly marked in HTML, JSON and charts and cannot be
combined with real experiments. No live quality, cost or cache-hit result is
claimed: earlier Claude smoke requests received HTTP 429, and Luna was not
exercised. The difficult hand-selected sample does not estimate production error
rates or establish significance for small score differences.

Tests are grouped with the implementation boundaries in `tests/benchmark/`:
contracts/scoring, execution/evidence, reviewed corpus, and reports/diagnostics.
Provider requests in tests are mocked; fixture catalog IDs are checked against
saved verification evidence.
