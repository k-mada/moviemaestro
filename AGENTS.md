# Agent Instructions

This project uses **bd** (beads) for issue tracking. Run `bd prime` for full workflow context.

## Quick Reference

```bash
bd ready              # Find available work
bd show <id>          # View issue details
bd update <id> --claim  # Claim work atomically
bd close <id>         # Complete work
bd dolt push          # Push beads data to remote
```

## Non-Interactive Shell Commands

**ALWAYS use non-interactive flags** with file operations to avoid hanging on confirmation prompts.

Shell commands like `cp`, `mv`, and `rm` may be aliased to include `-i` (interactive) mode on some systems, causing the agent to hang indefinitely waiting for y/n input.

**Use these forms instead:**
```bash
# Force overwrite without prompting
cp -f source dest           # NOT: cp source dest
mv -f source dest           # NOT: mv source dest
rm -f file                  # NOT: rm file

# For recursive operations
rm -rf directory            # NOT: rm -r directory
cp -rf source dest          # NOT: cp -r source dest
```

**Other commands that may prompt:**
- `scp` - use `-o BatchMode=yes` for non-interactive
- `ssh` - use `-o BatchMode=yes` to fail instead of prompting
- `apt-get` - use `-y` flag
- `brew` - use `HOMEBREW_NO_AUTO_UPDATE=1` env var

## MFL Vulture snapshots

`POST /mfl/vulture-snapshot` (bearer `WORKER_SHARED_SECRET`, body `{ "job_id": "<uuid>" }`; unknown fields such as a legacy `"source": "live"` are ignored) returns `202 { job_id, status }` and runs `app/mfl/snapshot_job.run` in the background. bpdiscord inserts the `mflv_jobs` row first; the job reports through it with `JobState(..., table="mflv_jobs")`, phase `store`.

- The job fetches Vulture's live leaderboard feed plus the hub page for its "Updated" date (hub failure only leaves `vulture_updated_on` null) and stores it with `source='live'`. The DB still allows `source='wayback'` for a later milestone; the worker has no path that writes it.
- Each fetched body is keyed by the SHA-256 of its decoded JSON. A `complete` snapshot with that hash makes the fetch a `duplicate`. A duplicate sets that snapshot's `last_seen_at` to this fetch (bpdiscord orders "latest" by it, so an A→B→A revert shows A) and moves `vulture_updated_on` forward if the hub date is later. A new snapshot starts with `last_seen_at = captured_at`.
- Otherwise every `loading` snapshot (left by a crashed run, whatever its hash) is deleted first: its `mflv_snapshot_players`, aliases and players whose `first_seen_snapshot_id` is it, then the row. This relies on bpdiscord allowing only one snapshot job, of either kind, to run at a time.
- Writes: raw gzip to the private `mflv-raw` bucket at `vulture/<hash>.json.gz`, then `mflv_snapshots` (`loading`), new `mflv_players`, `mflv_player_aliases`, `mflv_snapshot_players`, then `load_status='complete'`, and only then the matched players. No existing player ever points at a `loading` snapshot, so the delete stays safe.
- Captures can load out of order (an older capture after a newer one). A matched player takes the new `display_name` / `league_name` / `last_seen_snapshot_id` only if the snapshot's `captured_at` is later than its current last-seen snapshot's, and takes it as `first_seen_snapshot_id` only if earlier than its current first-seen snapshot's.
- Cancellation: bpdiscord sets the row to `cancelled`. The job checks before each capture and at every batch boundary of the store (before each insert/upsert batch and before `load_status='complete'`), stops writing, and stamps the row via `mark_cancelled`. The `loading` snapshot it leaves is deleted by the next run. Each batch boundary also calls `update_progress("store")`, so `updated_at` keeps moving during a long store (throttled to one write per 5 calls or 3 s).
- Per-film points (`app/mfl/film_solve.py`): after the store, stored or duplicate, a snapshot with neither `solved_at` nor `solve_error` is solved by least squares (numpy) over every roster that owns a film, and written to `mflv_snapshot_film_points` (`points` NULL for a film the rosters cannot separate), then `solved_at` is set. A max residual over 0.5 sets `solve_error`, adds a `solve` error to the job, writes no points, and the job still completes. Progress counts `solved`.
- Feed rows map to stable player ids through `app/mfl/player_matching.py`. A same-name row whose roster differs by more than one title is a different player (rosters never change). Ambiguous rows become new players and one aggregated `match` error on the job (count plus the first 20 names).

## MFL Box Office Mojo

`POST /mfl/box-office` (same auth and body as `/mfl/vulture-snapshot`) runs `app/mfl/box_office_job.run`, phase `box_office`, counters `pages` / `unchanged` / `rows`. It writes only facts; bpdiscord derives box-office points per request.

- Pages (`pages_to_fetch`): every daily chart (`/date/YYYY-MM-DD/`) and weekend chart (`/weekend/YYYYWnn/`: the week of its Friday in that calendar year, Jan 1–7 = W01; not ISO) from `MFL_SEASON_START` (2026-10-02) to yesterday in ET that is not in `mflv_bom_pages`, plus the last 7 days and last 2 weekends every run, because BOM replaces estimates with actuals. Daily pages go first (a weekend row needs its release). At most 120 per run; 1 s between fetches; UA `Mozilla/5.0 (compatible; moviemaestro/1.0; …)`.
- Each page is keyed by the SHA-256 of its parsed chart per `(kind, page_key)`; the raw HTML carries per-request ids. A known hash writes nothing. A page with no table yet stores nothing, so the next run fetches it again. Any per-page failure (HTTP, `BomFormatError` for a missing column header, a DB write) adds a job error and the run continues. A failed fact write deletes its page row, so the page is fetched again. Rows with fewer cells than the headers, and releases with a `-` total or day count, are skipped.
- Writes: raw gzip to `mflv-raw` at `bom/<kind>/<page_key>/<hash>.html.gz`, the `mflv_bom_pages` row, then `mflv_bom_releases` (daily rows set `release_start = date - days + 1`) and `mflv_box_office` (`To Date` per release per day), or `mflv_box_office_weekends` (the first row, keyed on the Sunday). A weekend whose No. 1 release is not in `mflv_bom_releases` yet stores nothing and adds a job error; the next run retries it.
- Cancellation is checked before each page.

## MFL awards

`POST /mfl/awards` (same auth and body) runs `app/mfl/awards_job.run`, phase `awards`, counters `events` / `categories` (parsed from the hub) / `drift` / `fetched` / `unchanged` / `rows`. It writes events and results only; bpdiscord matches categories and films and derives points per request.

- Calendar: `parse_calendar` on the hub page. An event not in `mflv_award_events` for `MFL_SEASON` is inserted with its categories and `wiki_page` from `WIKI_PAGES`. A stored event is **never updated**: Studio owns it. A changed date or points, or a new category, counts in `drift` and writes one log line per event (not a job error, so a deliberate Studio fix does not fail every run). Events match on `(name, kind)`, so renaming one in Studio makes the next run insert the hub's name again. If the categories insert fails, the new event row is deleted. A calendar failure adds a `calendar` error and the results step still runs.
- Results: events with a `wiki_page`, announced by today (ET), and either within 14 days or with no `wikipedia` rows yet, least recently fetched first. One parse-API call per page per run (nominations and winners share a page); 1 s between calls; UA `moviemaestro/1.0 (+…)`; `maxlag=5`; `redirects=1`, so a moved page still parses.
- A revision equal to `wiki_revid` writes nothing. No rows (a stub page, or a winners event with no bold rows yet) writes nothing and keeps `wiki_revid`, so the next run retries; 3+ days after `announced_on` it is also a job error. Otherwise: raw gzip to `mflv-raw` at `wikipedia/<event_id>/<revid>.wikitext.gz`, upsert the rows on the results unique key (every row for `nominations`, only `is_win` for `winners`), delete the event's `source='wikipedia'` rows no longer on the page, then set `wiki_revid` and `results_fetched_at`. A failed write keeps the previous rows and `wiki_revid`, so the next run retries. `source='manual'` rows are never touched.
- Any per-event failure adds a job error and the run continues. Cancellation is checked before each fetch.

## Diary backfill (local only)

`uv run python -m app.pipeline.diary_backfill --year 2026 [--user NAME ...] [--dry-run] [--no-enrich]` feeds bpdiscord's Wrapped page. Letterboxd blocks Railway's IP for diary HTML, so it runs from a residential machine with the service-role `.env`; there is no endpoint.

- Members: `Users` with `is_discord = true` (or the `--user` list). One page of 50 per `letterboxd_throttle.call`; a block stops the whole run, any other scrape error records the member as `failed` and moves on.
- `app/pipeline/user_diary.py` upserts `user_diary_entries` on `viewing_id` (date, rating as logged or NULL, rewatch, review flag) and writes one `user_diary_syncs` row per member and year. Only a `complete` scrape deletes that year's stored entries missing from Letterboxd; an empty scrape over stored entries is `suspect_empty` and deletes nothing.
- Then every slug from `get_missing_films` (which includes diary slugs) is scraped into `Films` (404 tombstones as in the refresh), and `Films.release_year` is filled from the diary's release year only where it is NULL.
- Last, unless `--dry-run` or `--no-enrich`, it runs bpdiscord's `yarn enrich:films --year Y --yes` in the bpdiscord checkout (`$BPDISCORD_DIR`, default `../bpdiscord`), so every logged film gets its TMDB details. The TMDB writes stay in bpdiscord, the one writer of the `ag_*` tables. A missing checkout or a failed enrich fails the run.
- Exit code 1 when a member failed, a film failed, or the run was blocked. Re-running is safe.

<!-- BEGIN BEADS INTEGRATION v:1 profile:minimal hash:ca08a54f -->
## Beads Issue Tracker

This project uses **bd (beads)** for issue tracking. Run `bd prime` to see full workflow context and commands.

### Quick Reference

```bash
bd ready              # Find available work
bd show <id>          # View issue details
bd update <id> --claim  # Claim work
bd close <id>         # Complete work
```

### Rules

- Use `bd` for ALL task tracking — do NOT use TodoWrite, TaskCreate, or markdown TODO lists
- Run `bd prime` for detailed command reference and session close protocol
- Use `bd remember` for persistent knowledge — do NOT use MEMORY.md files

## Session Completion

**When ending a work session**, you MUST complete ALL steps below. Work is NOT complete until `git push` succeeds.

**MANDATORY WORKFLOW:**

1. **File issues for remaining work** - Create issues for anything that needs follow-up
2. **Run quality gates** (if code changed) - Tests, linters, builds
3. **Update issue status** - Close finished work, update in-progress items
4. **PUSH TO REMOTE** - This is MANDATORY:
   ```bash
   git pull --rebase
   bd dolt push
   git push
   git status  # MUST show "up to date with origin"
   ```
5. **Clean up** - Clear stashes, prune remote branches
6. **Verify** - All changes committed AND pushed
7. **Hand off** - Provide context for next session

**CRITICAL RULES:**
- Work is NOT complete until `git push` succeeds
- NEVER stop before pushing - that leaves work stranded locally
- NEVER say "ready to push when you are" - YOU must push
- If push fails, resolve and retry until it succeeds
<!-- END BEADS INTEGRATION -->
