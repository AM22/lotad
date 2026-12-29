# Human review decisions

The user completed review of all 43 cases on December 27, 2026 UTC, approving
unmentioned cases as drafted. Earlier review covered through #2157; the final
review covered the remainder and resolved the general inclusion policy.
The initial 43 cases were marked reviewed, with the corrections below. Task
#16848 was added as a reviewed XFD on December 28, bringing the total to 44. A
reviewed label can intentionally require manual review: it is an approved
expected behavior, not a claim that every fact is known.

No production DB writes or paid model calls were made to apply this review.
The original 43 video snapshots and candidate pools remain unchanged; their hash is
`c75ecaf5351be3f025ce80838fe3be39fa2fc0def2b168b232a493c58a27f308`.
The expanded 44-case corpus has evidence hash
`d5b45e57c43a3dbb1a668fc401543a760e9532801a56fc9b93bb71b557ddf768`.
The comments supplement now targets that corpus; its comments and labels are
unchanged. Existing 43-case run directories remain bound to their saved inputs.
Additional public catalog GET evidence is in `review-catalog-evidence.json`.

## Corrections and decisions

| Case | Reviewed treatment |
|---|---|
| 9910 COMPLETE DARKNESS | Song 193087 is correct. Maswaki is arranger; baba seimajo is visual artist. Catalog Default roles and a correct PV link do not establish every credit. Because the description's “Artist” role is ambiguous, extraction accepts Maswaki or an unknown arranger, but never baba. |
| 9487 HELLTHRONE REPRISE | User identifies Fate of Sixty Years from the video image. Retain that reference fact; expect review from text alone, which does not supply the named source. |
| 998 Eientewi Set | Approved as a custom composite. Preserve the 26 recordings actually listed in the video, in that order. Do not add omitted album material. The saved 27-track release includes main and guest discs; this does not override the video list. |
| 6328 Beyond Eternal Night | Lunarians, Dawn, Person of Hourai and Ending label sections, not necessarily independent recordings. Reject Lunarians, Dawn and Ending as original-song names. Follow-up review removes Person of Hourai from the banlist because it can also name the valid earlier エクステンドアッシュ ～ 蓬莱人 source. Ending's actual Theme of Eastern Story source is reference-only. Recording-boundary uncertainty still warrants review. |
| 3702 Final-boss medley | User confirms one medley. Base description lacks named originals. Three supplied comments identify source themes in a separate input condition; approximate section timestamps are not exact timing targets or separate recordings. Creator attribution is still absent in the supplied text, so review remains expected. |
| 2157 東方白雪 promo | A talking introduction is followed around 2:30 by 幻想時計, song 175843. Not an XFD or the complete album. The description/website cannot establish this identity. Expect review; keep the observed song/title/start time in ungraded reference facts. Classification is ungraded for text-only input. |
| 3033 蛍狩り | Require the Japanese release title, supplied in the upload title, rather than the Korean uploader translation. Escarmew alone is the track arranger; the long credit list is album-wide. |
| 5992 무위자연 | User identifies the candidate as the 2017 album version and upload as a 2023 remaster. Expect medium-confidence review. Selecting song 159147 remains a strict false match, but receives an explicitly annotated related-version penalty of 2 by default instead of 10. No claim that the versions sound identical. |
| 12619 Korean cover | Likely AI vocal cover according to user, without a named singer/model. Keep review and unknown vocalist; do not copy the original singer or assume uploader performance. AI involvement is not required as an extraction fact from this sparse input. |
| 73 AI arrangement | Keep review for AI recordings under current policy. Illustrator is not arranger. No invented artist/model credit. |
| 3185 On Seeking U | Non-Touhou originals by Touhou artists are in scope. Original stub should resolve existing RD-Sounds and めらみぽっぷ identities. Both role fields and originality are required stub metadata. This benchmark checks names/roles, not live database artist-ID linkage. |
| 5021 Love! Library | The same inclusion policy resolves the anime-theme scope question; original stub remains expected. |
| 7101 Ai Yakumo theme | User confirms original composition for a fan character and Ümbra/umbrakinetic attribution. Original stub remains expected. |
| 9301 Trust me ! | Catalog establishes originality, but description does not. Source-only `is_original_composition` remains null; verified originality is reference-only enrichment. |
| 5051 KAGED In | User confirms arrangement and supplies a comment naming Legend of Kage. Title-based speculation from another model is not evidence. Base text requires review/unknown originality; comments condition expects an arrangement stub with that source and Wookywok attribution. |
| 3036 厄神様のカップルダンス | Song 46292 is correct; catalog originalVersionId and user identify 運命のダークサイド, song 577. Description has typos and repeats the arrangement title as the source. Do not require source-only extraction to recover the actual original. |
| 16848 Bullet of Darkness | User-confirmed AIR WINDOW XFD, added on December 28. Stored title says クロスフェード and description explicitly says クロスフェードデモ. Expect `preview` and `exclude`. No historical enrichment is needed. Circle members are not per-track artist credits. The dismissed task status is context, not the reason for exclusion. |

The other cases are approved as drafted, including remixer/original-arranger
credit alternatives and archived-video identification. Where source access is
limited, that limitation remains visible rather than masquerading as fresh video
verification.

## Input conditions and scoring

The follow-up results review confirmed the existing catalog IDs for task 70
(`song:139484`) and task 8596 (`song:45760`, referred to as task 85 in the notes).
Both already have catalog outcome `match`; their correct IDs are absent from the
saved candidate pools, so the fixed-pool expected action is `review`. They were
not deliberately removed as adversarial examples. Capture used archived candidates
and small searches based on historical extraction. In task 70 that historical
query was the circle, Like a rabbit; in task 3033 it was the Korean translation.

The Person of Hourai change above affects labels only and can be applied to saved
outputs by offline regrading. All video inputs and candidate pools retain the
same evidence hash. Task 9487 still retains Fate of Sixty Years in reference facts
without requiring that visual-only fact from text-only inputs.

`reference_facts` preserves reviewer-known facts without making them extraction
targets or model inputs. `input_limits` explains why some fields remain unknown or
ungraded. Neither is visible to a model. `review_flags` is now empty because the
label review is complete; a limitation is not an unresolved request for approval.

`related_version_matches` is a per-case, explicit list of less severe incorrect
selections. It never makes them correct, exempts unrelated songs, or permits IDs
outside the frozen pool. The severity weights remain configurable. Strict outcome
accuracy and false-match counts still expose the mistake.

`comment-supplement.json` contains only the four comments actually supplied by the
user, for #3702 and #5051, plus provenance and condition-specific labels. It defines
a separate input condition; description-only outputs are not graded as if they
had seen comments.

This is a curated information comparison, not a reproduction of production's
adaptive `request_more_context` step. It does not measure whether the model asks
for comments, whether an API relevance search returns the useful comments, or the
extra request latency/cost. That remains a distinct harness experiment.

The original 43 cases had no confirmed preview/exclusion positives after #2157
was corrected. #16848 adds one explicit positive using source text and user
review; catalog presence is not applicable to its exclusion. Its frozen empty
candidate pool records the lack of archived candidates, not a failed catalog
search. This enables an exclusion check, but one positive is not enough to
generalize exclusion recall.

## Separate follow-up work

- **AI attribution:** explore the user's proposed `AI (Other)` artist for primarily
  or exclusively generated arrangement/vocals when no model/service is credited.
  Preserve role distinctions, named-model attribution and uncertainty. Current
  cases stay review; this note does not implement a production policy or verify
  TouhouDB's current AI policy.
- **Genre extraction:** explicit title/description genre labels are useful. A
  future optional `genre_labels` field should retain exact evidence and its
  source, allow multiple/unknown values, and avoid guessing from artist/style
  reputation. Keep it separate from canonical song identity and TouhouDB tags
  until vocabulary/provenance and refresh behavior are defined.
- **Description retention:** production stores the supplied description as Text
  in `youtube_videos.description`; the benchmark freezes it too. The ingestion
  upsert inserts descriptions but does not refresh that column on conflict.
  Existing blobs enable later extraction, but their freshness is not guaranteed.
- **Source enrichment:** distinguish what source-only extraction can recover from
  information available after a successful catalog lookup. This harness does not
  yet grade post-match original-chain enrichment or actual LOTAD artist linking.
