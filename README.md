# moviemaestro

FastAPI service that orchestrates Letterboxd film data scraping for the [bpdiscord](https://github.com/k-mada/bpdiscord) Hater Rankings refresh pipeline.

Pulls user film ratings via [letterboxdpy](https://github.com/nmcassa/letterboxdpy) and writes results to Supabase. Runs as a long-lived service on Railway, triggered by an admin endpoint in bpdiscord.

## Endpoints

- `GET /healthz` — liveness probe
- `POST /start` — kicks off a refresh job. Bearer auth via `WORKER_SHARED_SECRET`. Body `{ "job_id": "<uuid>" }`. Returns 202.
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

## Diary backfill (local only)

Syncs Discord members' Letterboxd diaries into Supabase for bpdiscord's Wrapped
page. Letterboxd blocks Railway's IP for diary HTML, so run it from a
residential machine with the service-role `.env`. There is no endpoint.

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

Railway pulls from `main` and uses [`railway.json`](./railway.json). Required env vars on the service: `SUPABASE_URL`, `SUPABASE_SERVICE_ROLE_KEY`, `WORKER_SHARED_SECRET`.
