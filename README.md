# moviemaestro

FastAPI service that orchestrates Letterboxd film data scraping for the [bpdiscord](https://github.com/k-mada/bpdiscord) Hater Rankings refresh pipeline.

Pulls user film ratings via [letterboxdpy](https://github.com/nmcassa/letterboxdpy) and writes results to Supabase. Runs as a long-lived service on Railway, triggered by an admin endpoint in bpdiscord.

## Endpoints

- `GET /healthz` — liveness probe
- `POST /start` — kicks off a refresh job. Bearer auth via `WORKER_SHARED_SECRET`. Body `{ "job_id": "<uuid>", "backfill_years": [2024] }` (`backfill_years` optional: at most 5 unique years, 2011 to the current year). Returns 202.
- `POST /mfl/vulture-snapshot` — stores a snapshot of Vulture's Movie Fantasy League leaderboard. Bearer auth. Body `{ "job_id": "<uuid>" }`. Returns 202. See `AGENTS.md`.

## Local development

Uses [uv](https://docs.astral.sh/uv/) for env + dependency management (`brew install uv`).

```bash
cp .env.example .env      # fill in real values (first time only)
uv run uvicorn app.main:app --reload --timeout-graceful-shutdown 5   # syncs deps into .venv, then serves
```

Serves on http://127.0.0.1:8000 (interactive docs at `/docs`). `uv run` creates
`.venv` and installs from `uv.lock` on first use, so there's no separate setup
step. Shortcuts: `make run`, `make test`.

## Bulk refresh phases

A `/start` job runs six phases in order: `user_scrape` (film grid for every
`Users` row), `diary_sync` (each Discord member's diary for the current year,
plus the previous year in January, plus any `backfill_years`), `missing_films`,
`film_ratings`, `release_years` (fills NULL `Films.release_year` from the diary)
and `tmdb_enrich`. `tmdb_enrich` calls bpdiscord's
`POST /api/internal/enrich-films` in batches of 25; set `BPDISCORD_URL` to the
bpdiscord server (for example `http://127.0.0.1:3001`), or the phase is skipped.
Letterboxd blocks Railway's IP for diary HTML, so run bulk refreshes through a
local worker.

## Diary backfill CLI (local only)

The bulk refresh covers regular diary syncs, and its `backfill_years` covers
past years from the bpdiscord admin page. This CLI does the same diary work for
runs without bpdiscord. Run it from a residential machine with the service-role
`.env`.

```bash
uv run python -m app.pipeline.diary_backfill --year 2026
```

| Flag | Effect |
| --- | --- |
| `--year Y` | Diary year to sync. Default: current year (UTC). |
| `--user NAME` | Sync only this Letterboxd user. Repeatable. Default: every `Users` row with `is_discord = true`. |
| `--dry-run` | Scrape and report. Write nothing. Skips enrich. |
| `--no-enrich` | Skip bpdiscord's `yarn enrich:films` step. |

After the diary sync, it scrapes missing `Films` rows, fills NULL
`Films.release_year` from the diary, then runs `yarn enrich:films --year Y --yes`
in the bpdiscord checkout (`$BPDISCORD_DIR`, default `../bpdiscord`). Exit code
is 1 if a member or film failed, or if Letterboxd blocked the run. Re-running is
safe. Details in `AGENTS.md`.

## Tests

```bash
uv run pytest   # or: make test
```

## Deployment

Railway pulls from `main` and uses [`railway.json`](./railway.json). Required env vars on the service: `SUPABASE_URL`, `SUPABASE_SERVICE_ROLE_KEY`, `WORKER_SHARED_SECRET`. Optional: `BPDISCORD_URL` (enables `tmdb_enrich`).
