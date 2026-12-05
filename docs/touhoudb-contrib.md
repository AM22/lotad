# TouhouDB contributions

Song edits publish immediately. `Draft`, `Finished`, `Approved`, and `Locked`
describe the song entry's status; they do not provide an unpublished edit queue.
Adding a PV preserves that status and all other editable fields.

## Service evidence

Inspected on 2026-12-05:

- The live login page serves `/assets/index-B3Nljohi.js`. Its user repository
  posts JSON containing `userName`, `password`, and `keepLoggedIn` to
  `/api/users/login`. Its song repository posts multipart `contract` JSON to
  `/api/songs/{id}`. It does not request an antiforgery token or set a
  `requestVerificationToken` header.
- An unauthenticated `GET /api/users/current` returns a redirect to
  `/User/Login?ReturnUrl=...`. The session recognizes that redirect without
  following it or trying to parse the login page as JSON.
- `GET /api/songs/{id}/for-edit` is publicly readable. Its live contract includes
  `id`, `status`, `pvs`, names, artists, and other editable fields. Preview can
  use this endpoint without authentication; publishing still requires login.
- `/api/antiforgery/token` redirects to an error page with HTTP 404. It is not
  part of the deployed client's login flow.
- [Upstream login](https://github.com/VocaDB/vocadb/blob/e618dbf47373e0a4491160e0b66b849dd0973f27/VocaDbWeb/Controllers/Api/UserApiController.cs#L1164)
  returns HTTP 204 on success and issues the authentication cookie.
- [Upstream song updates](https://github.com/VocaDB/vocadb/blob/e618dbf47373e0a4491160e0b66b849dd0973f27/VocaDbModel/Database/Queries/SongQueries.cs#L1346)
  apply entry status and PV changes directly inside the update transaction.

The service is the authority. A source inspection or mocked response is not
proof that an authenticated request succeeded against the deployed version.

## Verification

Run real, read-only service checks outside CI:

```sh
LOTAD_LIVE_TOUHOUDB=1 uv run pytest tests/test_contrib_live.py -v
```

The authenticated check uses `.cache/touhoudb_session.json`, or the explicit
`TOUHOUDB_SESSION_PATH` environment variable. It skips if no saved session
exists. After the CLI PR is installed, run `uv run lotad contrib login` locally
to create that session; the password is prompted without echo and is not saved.
Session cookies are written atomically to an owner-only file.

The live tests make no song-edit POSTs. Offline tests cover failure handling,
payload preservation, and review invalidation. They do not establish the service
contract. A real write smoke test must use an individually reviewed song/PV pair:
check the public entry before and after, confirm status and unrelated metadata
stay unchanged, and confirm a second attempt detects the existing PV.

The CLI re-fetches the editable contract after confirmation and refuses a stale
preview. The service does not provide an atomic compare-and-swap here; another
editor can still change a song between that final read and the POST.

## CLI workflow

```sh
uv run lotad contrib login
uv run lotad contrib status
uv run lotad contrib add-videos --limit 5
uv run lotad contrib add-videos --apply --limit 1
```

Login/status need only the TouhouDB settings. Candidate discovery also needs the
normal LOTAD catalog configuration. Preview is the default; `--dry-run` is an
explicit alias. Both modes fetch each candidate's current editable contract;
only apply loads and verifies the saved session. Existing YouTube PVs are skipped.

`--apply` shows the song, video, uploader, retained entry status, and edit note.
It prompts for PV type and then for confirmation of that individual live edit.
The default PV type is Reprint; choose Original only after verifying that the
uploader is the artist. Display-name similarity alone is not evidence of that.
There is no automatic or bulk confirmation option.

Candidate selection uses the newest available active individual upload, with
stable ordering when timestamps tie. Failures return exit code 1. Expired
sessions, rate limits, and network failures stop the batch and report how many
candidates were unattempted. Writes are never automatically retried: a timeout
can occur after an edit was accepted, so inspect the entry before retrying.
