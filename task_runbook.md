# Task Runbook

SQL queries and investigation steps for each task type. Run these against the
Postgres database to gather context before resolving a task.


## Touhou Wiki enrichment with a browser

When the direct HTTP client encounters Cloudflare challenges, use a visible
browser session:

```sh
uv run lotad originals enrich --game EoSD --dry-run --browser
```

LOTAD uses installed Google Chrome, or Playwright Chromium if Chrome is
unavailable. To install Chromium:

```sh
uv run playwright install chromium
```

Keep the opened window available. If a challenge appears, complete it there;
LOTAD waits up to 120 seconds and resumes automatically when API JSON loads.
Use `--browser-challenge-timeout 300` to allow more time. A closed window or an
unfinished challenge stops the operation with an error. Browser automation may
still be challenged or blocked; this option does not guarantee access.

All requests stay inside the same browser session. Its temporary profile is
separate from your personal browser and removed when the command exits normally
or unwinds an error. No cookies are exported to the HTTP client. Successful API
responses are cached in memory for the current run; browser mode does not use
the HTTP client's disk cache. A new command starts a fresh session.

The parser, matching, and review-task behavior are shared with HTTP mode.
`--dry-run` prevents database writes in either mode. Omit it to apply enrichment
once the preview is satisfactory. Live writes commit per theme/task operation;
a later browser failure does not roll back earlier committed themes.


## Reviewing wiki enrichment tasks

Run `uv run lotad tasks resolve <task-id>` for a wiki task. Missing-theme
resolution offers separate paths:

- **S — same work:** shows the existing Local ID / Name / Stage / Boss table.
  Pick a displayed ID. For classified themes, choose **A** to apply wiki
  stage/boss values, or **P** to preserve the canonical original's metadata
  when the wiki theme is an arrangement of it.
- **O — older work:** search stored Japanese/romanized titles, or use **B** to
  browse works. Work browsing accepts a displayed choice or an abbreviation
  such as UFO. Song results use page-local choice numbers, with 12 entries per
  page and **N/P** navigation. **Q** returns to the previous menu. English title
  search works only when that text exists in the stored title fields.

Eligible works include games (including side games), music CDs such as Hifuu albums,
and books with accompanying CDs. Older-work eligibility uses canonical series
order where both works are games with that order; otherwise it uses the same
or an earlier release year. Same-year works are included
when only years can be compared, since their release order is unknown. Unknown
dates are excluded. Saving rechecks eligibility.

Older-work matches always preserve the base original's stage/boss values.
Same-work preservation uses the same canonical-mapping behavior. Enrichment
reuses each source-work/title mapping without applying arrangement metadata or
characters automatically. Any needed character review confirms the final set.
Multiple source themes can map to one existing
original without creating duplicate originals. Character review is only queued
when there are unresolved or conflicting names, incomplete source evidence, or
lower-confidence assignments. Existing HIGH-confidence links covering all named
characters are reused. No review is queued for an empty set when the source also
proposes no characters. One open/in-progress review retains all source evidence.

Character review shows each source and the current assignments. Confirming a
selection replaces the original's character set with HIGH-confidence links;
subsequent enrichment preserves that selection. Existing confirmed sets are not
reopened by later mappings. Dismissing a task does not establish a confirmed
mapping. Nothing is saved until the match/character confirmation is accepted.

### Adding a character absent from TouhouDB

The character catalog accepts local entries with no TouhouDB ID. For example:

```sh
uv run lotad db add-character --name 'Five Magic Stones' --first-work SoEW
uv run lotad tasks resolve 14769
```

Use **E** in the review wizard and enter the local ID printed by `add-character`.
The English name is also stored as the wiki-matching name; use `--romanized-name`
when supplying a Japanese name. Duplicate names and unknown work abbreviations
are rejected. Adding the character itself does not resolve a task or assign a song.

### Repairing book soundtrack work assignments

```sh
uv run lotad originals backfill-book-works
uv run lotad originals backfill-book-works --apply
```

The first command previews new book works, corrected album identities, and
originals that will move to their source book. The second applies those changes
in one transaction. It preserves titles, reviewed stage/boss values, and character
links. Source albums are verified TouhouDB identities; EP/Single plus release year
is insufficient to distinguish a book soundtrack from a music CD. Earlier game
originals reissued on book CDs retain their game association. Missing catalog
originals are listed separately for targeted `originals scrape --song-id` review.

After the repair, match the corresponding wiki tasks through **O — older work**.
Wind God Girl is in BAiJR; Watatsuki's Spell Card ~ Lunatic Blue is in SSiB.

---

## DROPPED_VIDEO

A dropped-video task can represent an unavailable upload that remains in a
playlist, or an entry removed from a higher-rated playlist. Read the reason
and source playlist before choosing an action.

| Observation | Sync behavior |
|---|---|
| Deleted/private placeholder still listed, in any playlist | Preserve known metadata, mark unavailable, create or update a review task |
| Entry absent from playlist 3 / eval, previously available, with no move or surviving song association | Move to unsaved |
| Same absence from MEGAMIX / pq / REVAL | Create a removal-review task |
| Previously unavailable entry disappears | Soft-delete the association and resolve its dropped-video task |

Absence is determined from a complete playlist response. If an upload becomes
unavailable and disappears between polls, sync only has its last recorded
availability; it does not separately probe missing video IDs. Limited syncs
skip removal handling.

### Task `data` fields

| Field | Description |
|---|---|
| `video_id` | YouTube 11-character video ID |
| `title` | Last known title when available; otherwise the deleted/private placeholder |
| `position` | 0-based index of this video in the YouTube playlist |
| `playlist_db_id` | Internal `playlists.id` the video belongs to (nullable if ingested outside a playlist) |
| `reason` | `deleted` or `removed_from_playlist` for sync-created tasks; may be absent on ingestion tasks |
| `note` | Explanation or resolution context, when present |
| `playlist_song_id` / `playlist_song_ids` | Association(s) affected by sync, including every track of composite videos |
| `source_playlist_db_id` | Source playlist for validating removal actions |

### Step 1 — Get playlist info

```sql
SELECT id, name, youtube_playlist_id
FROM playlists
WHERE id = <playlist_db_id>;
```

Use `youtube_playlist_id` to open the playlist on YouTube:
`https://www.youtube.com/playlist?list=<youtube_playlist_id>`

Navigate to position `<position + 1>` (1-based on YouTube) to see what is
directly before and after the gap.

### Step 2 — Channel distribution in the playlist

See which circles/channels appear most around the dropped video's position,
to estimate the dropped video's origin.

```sql
SELECT
    yv.channel_name,
    COUNT(*) AS track_count
FROM playlist_songs ps
JOIN youtube_videos yv ON yv.id = ps.youtube_video_id
WHERE
    ps.playlist_id = <playlist_db_id>
    AND ps.removed_at IS NULL
    AND yv.is_available = TRUE
GROUP BY yv.channel_name
ORDER BY track_count DESC;
```

### Step 3 — Songs near the dropped position (by DB insertion order)

`playlist_songs` does not store the original YouTube playlist position.
`added_at` approximates insertion order within a single ingest run, which
correlates with position order.

```sql
SELECT
    yv.video_id,
    yv.title,
    yv.channel_name,
    ps.added_at
FROM playlist_songs ps
JOIN youtube_videos yv ON yv.id = ps.youtube_video_id
WHERE
    ps.playlist_id = <playlist_db_id>
    AND ps.removed_at IS NULL
ORDER BY ps.added_at
LIMIT 20 OFFSET GREATEST(0, <position> - 10);
```

> **Note:** `OFFSET <position> - 10` is an approximation. For a more accurate
> neighbourhood, open the YouTube playlist directly (Step 1) and look at the
> surrounding entries.

### Step 4 — Resolution

Run `uv run lotad tasks resolve <task_id>`:

- **U** moves the still-matching associations to unsaved and resolves the task.
- **D** soft-deletes those associations and dismisses the task.
- **I** dismisses the task without changing playlist associations.

U and D validate the source playlist, video, and song identities before writing.
If the association was replaced or no longer exists, they leave the task open.
A composite video's task covers all of its matching track associations.

---

## Bulk metadata refresh queries

`lotad sync refresh-metadata --csv path.csv` accepts a CSV with one `song_id`
column. Generate the input by running these queries in Supabase and using
"Export as CSV":

### Eastern Story review candidates

This query finds songs whose only original link is テーマ・オブ・イースタンストーリー.
They are candidates for review, not proof of an incorrect mapping.

~~~sql
SELECT s.id AS song_id
FROM songs s
JOIN song_originals so ON so.song_id = s.id
JOIN original_songs o ON o.id = so.original_song_id
WHERE s.touhoudb_id IS NOT NULL
GROUP BY s.id
HAVING COUNT(*) = 1 AND BOOL_AND(o.touhoudb_id = 2445);
~~~

Refresh follows the primary original-version chain and TouhouDB song references
in notes and enabled web links on every non-leaf entry, including the arrangement
itself. No `Originals:` heading or link-description label is required. Shared
branches are resolved once per song. Cycles, depth limits, and failed source
fetches abort that song's refresh rather than replacing its links with a partial
set. Unofficial/Reference web links are included; the separate alternate-versions
relationship is not traversed. As before, note and web-link song references are
source candidates, not proof of an official original; their chains are resolved
and catalog membership still determines which originals can be linked.

The default catalog scrape selects Original entries by ZUN and U2 Akiyama.
Official themes classified as Arrangement need explicit, reviewed IDs:

~~~sh
uv run lotad originals scrape --song-id 107 --song-id 811 --dry-run
uv run lotad originals scrape --song-id 107 --song-id 811
~~~

These IDs are Snow or Cherry Petal and Newshound, respectively. The targeted
scrape upserts catalog entries and links waiting missing-original tasks; it does
not re-run source discovery for every arrangement. Refresh affected songs after
backfilling. `refresh-metadata --song-id` expects **internal LOTAD song IDs**,
whereas `originals scrape --song-id` expects **TouhouDB IDs**. Previously selected
Eastern Story-only songs can stop matching the query above once catalog links
are filled, so retain their internal IDs before backfilling.

### Refresh semantics and migrations

Run Alembic through revision 0015 before using this branch. A complete successful
resolution replaces upstream original links, including clearing them when
TouhouDB removes the original version. Manual links marked
song_originals.is_manual = TRUE survive refresh, as do links extracted for stubs
and retained during their promotion. The migration marks existing stub links
as manual; other existing links are treated as upstream, matching the current
application's write paths. If you inserted overrides directly with SQL on linked
songs, mark those links is_manual = TRUE before refreshing.

When some resolved IDs are absent from the original catalog, refresh adds the
known links, preserves existing links, and raises a FILL_MISSING_INFO task for
the missing IDs. Add the missing originals and refresh that song again to replace
the old upstream set. Failed HTTP requests, cycles, or depth-limited resolution
roll back the song's refresh and increment the error count.

Revision 0015 allows independent dropped-video tasks for the same upload in
different playlists while retaining one open task per upload and playlist.

Playlist sync does not refresh metadata for every existing linked song. An
upstream correction requires an explicit refresh-metadata run.

### Other one-off pulls

Use the same pattern: write a query that returns `song_id`, export CSV, run
`lotad sync refresh-metadata --csv path.csv`.  Or use the built-in filter
presets:

- `--filter missing-lyricist` — songs with `has_lyrics=true` and no LYRICIST credit
- `--filter zero-duration`    — songs with NULL or 0 `duration_seconds`
- `--filter stub-retry`       — stub songs (no `touhoudb_id`) with non-ORIGINAL `song_type`
