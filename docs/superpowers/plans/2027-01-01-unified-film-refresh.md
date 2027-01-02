# Unified Film Refresh Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** One click on bpdiscord's AdminRefresh runs the grid scrape, the diary sync, missing films, film ratings, the release-year fill and TMDB enrichment as one `refresh_jobs` run, and the same button can add past diary years (backfill).

**Architecture:** The moviemaestro orchestrator gets three new phases (`diary_sync`, `release_years`, `tmdb_enrich`) around the existing three. TMDB enrichment stays in bpdiscord's TypeScript. The worker drives it in batches through a new secret-protected bpdiscord endpoint, so each request is short (safe on Vercel) and the worker can report progress and check for cancel between batches. bpdiscord passes optional `backfill_years` to `/start`. The worker adds them to the default years (the current year, plus the previous year during January).

**Tech Stack:** Python 3 / FastAPI / supabase-py / httpx / pytest (moviemaestro). Express / Drizzle / vitest / React (bpdiscord).

**Spec:** beads `moviemaestro-bkz` (findings and acceptance criteria).

## Global Constraints

- Phase order for the bulk job: `user_scrape`, `diary_sync`, `missing_films`, `film_ratings`, `release_years`, `tmdb_enrich`.
- The per-user path (`/scrape-user`, `lbusername` set) runs only the old three phases. It runs on Railway, and Railway is blocked for diary HTML.
- Diary scope: `Users.is_discord = true` only. Grid scope: no change (every `Users` row).
- Default diary years: `[today.year]`, plus `today.year - 1` when `today.month == 1` (UTC).
- `backfill_years`: optional, at most 5 unique integers, each `2011 <= y <= current UTC year`. Letterboxd launched in 2011.
- Enrichment endpoint: `POST /api/internal/enrich-films`, `Authorization: Bearer <WORKER_SHARED_SECRET>`, batch `limit` 1–50 (worker sends 25), `skip_ids` at most 5,000.
- New worker env var: `BPDISCORD_URL` (optional). If it is not set, `tmdb_enrich` logs a skip and the job still completes.
- A failure in `tmdb_enrich` or `release_years` is recorded in `errors[]` and does not fail the job. The Letterboxd data is already stored.
- A Letterboxd block in `diary_sync` aborts the run through `JobBlocked("diary_sync", e)`, the same as `user_scrape`.
- No change to the `diary_backfill` CLI behavior. It only imports the moved helpers.
- Either repo can deploy first. An old worker ignores `backfill_years` (pydantic drops extra fields). A new worker without `BPDISCORD_URL` skips enrichment.

## Review Focus

1. **January run** (today 2027-01-01): a run with no backfill syncs 2026 and 2027, so entries logged late for December are captured. Test in Task 1.
2. **A TMDB id that fails every time**: the enrichment loop ends. It does not ask for the same id again. Test in Task 3.
3. **bpdiscord is down or returns 401/5xx**: the job ends `completed` with one `tmdb_enrich` error for each year, and it does not hang. Test in Task 3.
4. **A private or empty diary for a member**: the status is recorded as `failed` or `suspect_empty`, an `errors[]` entry is added, and the other members continue. Test in Task 2.
5. **Cancel during `tmdb_enrich`**: the job stops before the next batch. Test in Task 3.

---

## Part 1: moviemaestro (one PR)

### Task 1: Move the shared diary helpers and add default years

**Files:**
- Modify: `app/pipeline/users.py` (add `fetch_discord_members`)
- Modify: `app/pipeline/user_diary.py` (add `default_diary_years`)
- Modify: `app/pipeline/backfill_years.py` (receive `fill_release_years`; it uses the module's `MIN_YEAR` and `_max_year()`)
- Modify: `app/pipeline/diary_backfill.py` (delete `discord_members` and `fill_release_years`, import them)
- Test: `tests/test_user_diary.py`, `tests/test_pipeline_leaves.py`

**Interfaces:**
- Produces: `fetch_discord_members(supabase: Client) -> list[str]`: sorted, trimmed, unique `lbusername` where `is_discord`.
- Produces: `backfill_years.fill_release_years(supabase: Client, release_years: dict[str, int]) -> int`: moved; same behavior.
- Produces: `default_diary_years(today: date) -> list[int]`: ascending.

- [ ] **Step 1: Write the failing tests**

```python
def test_default_diary_years_mid_year():
    assert default_diary_years(date(2027, 6, 1)) == [2027]

def test_default_diary_years_january_includes_previous_year():
    assert default_diary_years(date(2027, 1, 1)) == [2026, 2027]
    assert default_diary_years(date(2027, 1, 31)) == [2026, 2027]
    assert default_diary_years(date(2027, 2, 1)) == [2027]

def test_fetch_discord_members_only_discord_trimmed(sb):
    sb.insert_users(" alice ", "bob", is_discord=True)
    sb.insert_users("carol", is_discord=False)
    assert fetch_discord_members(sb) == ["alice", "bob"]
```

Add a direct `fill_release_years` test to `tests/test_backfill_years.py` (NULL-only, implausible year dropped).

- [ ] **Step 2: Run the tests.** `uv run pytest tests/test_user_diary.py tests/test_pipeline_leaves.py -v`. Expected: FAIL (ImportError).
- [ ] **Step 3: Implement.** Move the code. Change `diary_backfill.run` to call `fetch_discord_members`.
- [ ] **Step 4: Run the full suite.** `uv run pytest`. Expected: PASS.
- [ ] **Step 5: Commit** `refactor(pipeline): share diary helpers with the orchestrator`.

### Task 2: Orchestrator phases `diary_sync` and `release_years`

**Files:**
- Modify: `app/pipeline/orchestrator.py`
- Test: `tests/test_orchestrator.py`

**Interfaces:**
- Consumes: Task 1 functions. `sync_member_year(supabase, lbusername, year) -> SyncResult` (no change).
- Produces: `run(supabase, job_id, *, table, lbusername=None, backfill_years: list[int] | None = None, today: date | None = None) -> None`. `today` is for tests only. The default is the current UTC date. Task 3 adds `enrich`.
- Produces progress keys: `diary_sync = {processed, total, current, entries, deleted, failed}` where `total = members × years` and `current = "<user>/<year>"`. `release_years = {filled}`.

- [ ] **Step 1: Write the failing tests** (stub `user_diary.scrape_diary_year` with the monkeypatch pattern that `_stub_letterboxdpy` uses)

```python
async def test_bulk_run_phase_order(sb, monkeypatch):
    # record phases from every set_phase write
    assert phases == ["user_scrape", "diary_sync", "missing_films",
                      "film_ratings", "release_years"]

async def test_diary_sync_years_are_defaults_plus_backfill(sb, monkeypatch):
    await orchestrator.run(sb, JOB_ID, table="refresh_jobs",
                           backfill_years=[2024], today=date(2027, 1, 1))
    assert synced == {(u, y) for u in ("alice", "bob") for y in (2024, 2026, 2027)}

async def test_diary_sync_skips_non_discord_users(sb, monkeypatch): ...
    # carol (is_discord False) is grid-scraped but never diary-synced

async def test_diary_member_failure_recorded_and_run_continues(sb, monkeypatch):
    # alice scrape raises PrivateRouteError
    job = sb.get_refresh_job(JOB_ID)
    assert job["status"] == "completed"
    assert {"phase": "diary_sync", "item": "alice/2027"} <= job["errors"][0].items()
    assert job["progress"]["diary_sync"]["failed"] == 1

async def test_suspect_empty_is_an_error_entry(sb, monkeypatch): ...

async def test_diary_block_fails_job_blocked(sb, monkeypatch):
    # scrape raises a block error -> status failed, errors[-1]["reason"] == "letterboxd_blocked",
    # phase "diary_sync", film_ratings never ran

async def test_release_years_filled_from_diary(sb, monkeypatch):
    assert job["progress"]["release_years"]["filled"] == 1

async def test_per_user_run_has_no_diary_phases(sb, monkeypatch):
    # table="user_scrape_jobs", lbusername="alice" -> phases == old three
```

- [ ] **Step 2: Run the tests.** `uv run pytest tests/test_orchestrator.py -v`. Expected: the new tests FAIL.
- [ ] **Step 3: Implement** `_phase_diary_sync(state, supabase, years) -> dict[str, int]` (returns the merged `release_years`) and `_phase_release_years(state, supabase, release_years) -> None`. Check for cancel before each member-year. Catch `letterboxd_throttle.is_block_error` and raise `JobBlocked("diary_sync", e)`. Record `failed` and `suspect_empty` with `state.add_error("diary_sync", f"{u}/{y}", result.error)`. Wrap each synchronous supabase call (`fetch_discord_members`, `fill_release_years`) in `asyncio.to_thread`. Use the error pattern of `diary_backfill._sync_or_record_failure` so that a DB error for one member does not stop the phase. Put a `try` around `fill_release_years`: on an exception, call `add_error("release_years", "all", e)`.
- [ ] **Step 4: Run the full suite.** `uv run pytest`. Expected: PASS, and the old orchestrator tests do not change.
- [ ] **Step 5: Commit** `feat(orchestrator): sync diary years and fill release years in the bulk refresh`.

### Task 3: TMDB enrichment client and `tmdb_enrich` phase

**Files:**
- Create: `app/pipeline/tmdb_enrich.py`
- Modify: `app/pipeline/orchestrator.py` (replace the stub)
- Modify: `app/settings.py` (`bpdiscord_url: str | None = None`)
- Test: `tests/test_tmdb_enrich.py`

**Interfaces:**
- Produces: `@dataclass(frozen=True) EnrichConfig(base_url: str, secret: str)`.
- Produces: `@dataclass EnrichBatch(step: Literal["details", "dates", "done"], processed: int, not_on_tmdb: int, failures: list[tuple[int, str]], remaining: int)`.
- Produces: `async post_enrich_batch(http: httpx.AsyncClient, config: EnrichConfig, year: int, skip_ids: list[int], limit: int = 25) -> EnrichBatch`. It raises `httpx.HTTPError` on a transport error or a status that is not 2xx, and `ValueError` on an unknown step. The timeout is 120 s. Async, as in `app/mfl/` (no thread).
- Produces: `run(..., enrich: EnrichConfig | None = None, http: httpx.AsyncClient | None = None)`: new keywords on the Task 2 signature (`http` is for tests). The phase runs after `release_years`, and only in the bulk path.
- Produces progress key: `tmdb_enrich = {year, step, processed, remaining, not_on_tmdb, failed}`. When `enrich is None`, the value is `{step: "skipped"}`.
- The wire contract is the endpoint contract in Task 5. JSON keys are snake_case.

- [ ] **Step 1: Write the failing tests** (`httpx.MockTransport`)

```python
def test_post_enrich_batch_sends_contract():
    # asserts POST {base}/api/internal/enrich-films, Bearer secret,
    # json == {"year": 2026, "limit": 25, "skip_ids": [7]}

async def test_phase_loops_until_done(sb):
    # transport replies details(remaining 30) -> details(remaining 5) -> dates -> done
    assert job["progress"]["tmdb_enrich"]["step"] == "done"

async def test_failed_ids_are_skipped_next_batch(sb):
    # batch 1 fails id 42 -> batch 2 request skip_ids contains 42; errors[] has item "tmdb 42"

async def test_no_progress_batch_stops_year(sb):
    # processed 0, failures [], step "details" -> one error, loop ends

async def test_bpdiscord_5xx_records_error_and_job_completes(sb): ...
async def test_bulk_run_phase_order_includes_tmdb_enrich(sb): # extend the Task 2 order test to six phases
async def test_missing_url_skips_phase(sb):  # enrich=None -> step "skipped", log line "tmdb_enrich: skipped", status completed
async def test_cancel_between_batches(sb): # cancel set after batch 1 -> status cancelled, one request sent
async def test_each_diary_year_enriched(sb):  # years [2026, 2027] -> requests for both
```

- [ ] **Step 2: Run the tests.** `uv run pytest tests/test_tmdb_enrich.py -v`. Expected: FAIL.
- [ ] **Step 3: Implement** `post_enrich_batch`, then `_phase_tmdb_enrich(state, enrich, years, client_factory=httpx.Client)`. For each year, loop until `step == "done"`. Add each failed id to `skip_ids` and to `errors[]`. If a batch has `processed == 0`, no failures and a step that is not done, stop that year with an error. On `httpx.HTTPError`, stop that year with an error. The call goes through `asyncio.to_thread`. Check for cancel before each batch.
- [ ] **Step 4: Run the full suite.** `uv run pytest`. Expected: PASS.
- [ ] **Step 5: Commit** `feat(orchestrator): drive bpdiscord TMDB enrichment as the last refresh phase`.

### Task 4: `/start` accepts `backfill_years` and wires enrichment config

**Files:**
- Modify: `app/main.py` (`StartRequest`, `start`, `_spawn`)
- Test: `tests/test_start.py`
- Modify: `README.md` (refresh now covers the diary; `BPDISCORD_URL`; the CLI is for runs without the UI), `.env.example` if present

**Interfaces:**
- Consumes: `orchestrator.run(..., backfill_years=, enrich=)` from Tasks 2–3.
- Produces: `StartRequest(job_id: UUID, backfill_years: list[int] | None = None)`. The validator applies the Global Constraints bounds and returns HTTP 422 on a bad value.

- [ ] **Step 1: Write the failing tests**

```python
def test_start_passes_backfill_years(client, spy_run):
    client.post("/start", json={"job_id": str(JOB), "backfill_years": [2024]}, headers=AUTH)
    assert spy_run.kwargs["backfill_years"] == [2024]

@pytest.mark.parametrize("bad", [[2010], [2999], [2024, 2024], [1, 2, 3, 4, 5, 6], ["x"]])
def test_start_rejects_bad_backfill_years(client, bad): ...  # 422

def test_start_without_years_is_unchanged(client, spy_run): ...  # backfill_years None
def test_enrich_config_from_settings(client, spy_run, monkeypatch): ...  # BPDISCORD_URL set -> EnrichConfig(url, secret); unset -> None
```

- [ ] **Step 2: Run the tests.** `uv run pytest tests/test_start.py -v`. Expected: FAIL.
- [ ] **Step 3: Implement.** `/scrape-user` passes neither `backfill_years` nor `enrich`.
- [ ] **Step 4: Run all gates.** `uv run pytest`, then the repo's lint and type gates as `tars:self-review` runs them. Expected: PASS.
- [ ] **Step 5: Commit** `feat(api): accept backfill_years on /start`.

---

## Part 2: bpdiscord (one PR)

### Task 5: Internal enrichment batch endpoint

**Files:**
- Modify: `src/server/middleware/cronAuth.ts` (generalize to `verifyBearerSecret(envVar)`, keep `verifyCronSecret`, add `verifyWorkerSecret`)
- Modify: `src/server/scripts/enrichFilms.ts` (add `enrichBatch`). The file stays in place: `runWithConcurrency` and `withTmdbRetry` live beside it in `scripts/`, and a move would double the diff for no behavior change.
- Create: `src/server/controllers/internalEnrichController.ts`, `src/server/routes/internalRoutes.ts`
- Modify: `src/server/server.ts` (mount `/api/internal`)
- Test: `src/server/__tests__/cronAuth.test.ts`, `src/server/__tests__/filmEnrichment.test.ts`, `src/server/__tests__/internalEnrich.test.ts`

**Interfaces:**
- Produces: `enrichBatch(year: number, opts: { limit: number; skipIds: number[]; concurrency?: number }) -> Promise<{ step: "details" | "dates" | "done"; processed: number; notOnTmdb: number; failures: Array<{ tmdbId: number; error: string }>; remaining: number }>`.
  - details: `planEnrichment(year).tmdbIds` minus `skipIds`. When the list has items, take the first `limit`, run `enrichOne` with concurrency 5, and set `remaining = list.length - batch.length`.
  - dates: else, `planReleaseDates(year)` minus `skipIds`, with `refreshDatesOne`.
  - done: else, `{ step: "done", processed: 0, remaining: 0 }`.
- HTTP: `POST /api/internal/enrich-films`, body `{ year, limit?, skip_ids? }`, 200 `{ step, processed, not_on_tmdb, failures: [{ tmdb_id, error }], remaining }`. `processed` = ids in this batch handled without an error (it includes `not_on_tmdb`); failed ids are only in `failures`. The worker stops a year when `processed` is 0 and `failures` is empty, or when `remaining` does not fall between two batches of the same step, so the endpoint must not give back an id it handled without an error, 400 on bad input, 401 on a bad secret, 500 if `TMDB_READ_API_TOKEN` is missing.
- Do not call `setTmdbTimeout` in the handler. It is global to the process, and it would change the interactive actor-graph calls.

- [ ] **Step 1: Write the failing tests**

```ts
it("verifyWorkerSecret accepts Bearer WORKER_SHARED_SECRET and rejects CRON_SECRET", ...)
it("enrichBatch returns details step and remaining for unenriched diary films", ...)   // seed like planEnrichment tests
it("enrichBatch excludes skipIds and moves to dates then done", ...)
it("enrichBatch reports a failing id in failures without throwing", ...)            // mock TMDB 500 like the existing enrichOne tests
it("POST /api/internal/enrich-films validates year, limit 1..50, skip_ids <= 5000", ...)  // 400s
it("POST /api/internal/enrich-films maps camelCase result to snake_case JSON", ...)
```

- [ ] **Step 2: Run the tests.** `cd src/server && NODE_ENV=test yarn test:lite`. Expected: the new tests FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run the tests and lint.** `yarn test:lite && yarn lint`. Expected: PASS.
- [ ] **Step 5: Commit** `feat(server): internal batched film-enrichment endpoint for the refresh worker`.

### Task 6: Trigger with backfill years and show the new phases

**Files:**
- Modify: `src/server/controllers/refreshJobController.ts` (`triggerRefresh` reads and validates `req.body.backfill_years`, and passes it to `/start` only when it is present)
- Modify: `src/client/services/api.ts` (`triggerRefresh(token, backfillYears?: number[])`)
- Modify: `src/client/hooks/useRefreshJob.ts` (`trigger(backfillYears?: number[])`)
- Modify: `src/client/components/AdminRefresh.tsx` (an optional "Backfill diary year" select: None, then years from `currentYear - 1` down to 2011; update the description copy)
- Modify: `src/client/types.ts` (`RefreshJobPhase` plus `diary_sync | release_years | tmdb_enrich`, with the progress shapes from Tasks 2–3)
- Modify: `src/client/components/JobProgress.tsx` (`PHASE_ORDER` in the Global Constraints order; labels "Diary sync", "Release years", "TMDB details")
- Test: `src/server/__tests__/refreshJobController.test.ts`, `src/client/__tests__/JobProgress.test.tsx`, an AdminRefresh test next to it

**Interfaces:**
- Consumes: the worker `/start` body `{ job_id, backfill_years? }` from Task 4.
- Produces: `parseBackfillYears(body: unknown, now: Date) -> number[] | undefined | { error: string }`, exported for tests. The bounds are the same as in the Global Constraints.

- [ ] **Step 1: Write the failing tests**

```ts
it("parseBackfillYears accepts [2024], rejects 2010, future year, duplicates, >5, non-integers", ...)
it("triggerRefresh returns 400 on invalid backfill_years before inserting a row", ...)
it("JobProgress renders six phases in order with diary_sync progress", ...)
it("AdminRefresh sends the selected backfill year, and nothing when None", ...)
```

- [ ] **Step 2: Run the tests.** Use `yarn test:lite` in `src/server` and in `src/client`. Expected: FAIL.
- [ ] **Step 3: Implement.** Validate before `dbInsertRunningJob`, so that a bad request does not leave a failed row.
- [ ] **Step 4: Run all gates.** `yarn lint` at the root, then `yarn test:lite` in both packages. Expected: PASS.
- [ ] **Step 5: Commit** `feat(admin): refresh job syncs diary years with optional backfill year`.

### Task 7: End-to-end check (local)

- [ ] Run the worker with `BPDISCORD_URL=<local bpdiscord server URL>`. Run the local bpdiscord server with the same `WORKER_SHARED_SECRET`. Before you start a server, make sure that no process holds its port.
- [ ] Click "Run refresh" with no backfill year. Expected: six phases; `diary_sync.total = 47 × 2` in January; status `completed`.
- [ ] Compare with the baseline: the duration against 11m13s, and the `user_diary_syncs` rows for 2026 and 2027 (`scraped_at` of today). Record the numbers in `moviemaestro-bkz`.
- [ ] Run `yarn enrich:films --year 2026 --dry-run` in bpdiscord. Expected: `To fetch: 0`, which shows that the phase did the CLI's work.

---

## Out of scope (file as follow-ups if wanted)

- A diary phase on the per-user `/fetcher` path (Railway is blocked).
- Removing the `diary_backfill` CLI. It stays as the path for runs without the UI.
- Conflicts: `moviemaestro-9t3` (orchestrator CancelledError) and `moviemaestro-5z4` (phase 1 page-by-page) also change `orchestrator.py`. Rebase on whichever merges first.
