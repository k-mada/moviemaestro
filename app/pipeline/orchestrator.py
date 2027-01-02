"""Top-level pipeline driver. One coroutine per refresh job.

Phases run sequentially:
  1. user_scrape   — for each user in Users, scrape rated
                     films via letterboxdpy, upsert UserFilms.
  2. diary_sync    — bulk only: sync each Discord member's diary for the
                     default years plus any backfill years.
  3. missing_films — call get_missing_films RPC, find films UserFilms or the
                     diary references but Films doesn't have.
  4. film_ratings  — for each missing slug, scrape Letterboxd average rating
                     + metadata via letterboxdpy.movie.Movie, upsert Films.
  5. release_years — bulk only: fill NULL Films.release_year from the diary.
  6. tmdb_enrich   — bulk only: drive bpdiscord's TMDB enrichment for each
                     diary year, in batches (skipped without a config).

Cancel handling: between every per-item operation we poll refresh_jobs.status.
If status is 'cancelled', we exit cleanly within ~10s (per-item latency dominates).

Per-item failures append to errors[] and continue. Structural failures
(unhandled exceptions, DB unreachable) flip the row to status='failed'.

All blocking calls go through asyncio.to_thread() so the event loop can
service cancel polling and so concurrency can be added later without
restructuring.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import date, datetime, timezone
from uuid import UUID

import httpx
from supabase import Client

from letterboxdpy.core.exceptions import ResourceNotFoundError

from app.pipeline import letterboxd_throttle
from app.pipeline.backfill_years import fill_release_years
from app.pipeline.film_ratings import scrape_and_upsert_film, tombstone_film
from app.pipeline.job_state import JobBlocked, JobCancelled, JobState
from app.pipeline.missing import get_missing_film_slugs, get_missing_film_slugs_for_user
from app.pipeline.tmdb_enrich import EnrichConfig, open_client, post_enrich_batch
from app.pipeline.user_diary import default_diary_years, sync_or_record_failure
from app.pipeline.user_films import scrape_and_upsert_user_films
from app.pipeline.users import fetch_discord_members, fetch_users

log = logging.getLogger("moviemaestro.orchestrator")


def _check_cancel(state: JobState) -> None:
    if state.should_stop():
        raise JobCancelled()


async def _phase_user_scrape(
    state: JobState, supabase: Client, lbusername: str | None = None
) -> None:
    state.set_phase("user_scrape", processed=0, total=0, current=None, films_added=0)
    # Per-user scope: only this one username; skip the DB roundtrip to
    # fetch_users.
    users = [lbusername] if lbusername else await asyncio.to_thread(fetch_users, supabase)
    total = len(users)
    state.update_progress("user_scrape", total=total)
    state.flush_progress()
    state.append_log(f"user_scrape: {total} users to process")

    films_added = 0
    for i, lbu in enumerate(users, start=1):
        _check_cancel(state)
        state.update_progress("user_scrape", current=lbu)
        try:
            count = await letterboxd_throttle.call(
                scrape_and_upsert_user_films, supabase, lbu
            )
            films_added += count
            state.update_progress(
                "user_scrape",
                processed=i,
                films_added=films_added,
            )
        except Exception as e:  # noqa: BLE001 — record + continue
            if letterboxd_throttle.is_block_error(e):
                # The block is IP-global: every remaining user would 403 too,
                # and hammering a flagged IP prolongs the block. Abort the run.
                raise JobBlocked("user_scrape", e) from e
            state.add_error("user_scrape", lbu, e)
            state.update_progress("user_scrape", processed=i)

    state.flush_progress()
    state.append_log(f"user_scrape complete: {films_added} films across {total} users")


async def _phase_missing_films(
    state: JobState, supabase: Client, lbusername: str | None = None
) -> list[str]:
    state.set_phase("missing_films", count=0)
    _check_cancel(state)
    if lbusername:
        slugs = await asyncio.to_thread(
            get_missing_film_slugs_for_user, supabase, lbusername
        )
    else:
        slugs = await asyncio.to_thread(get_missing_film_slugs, supabase)
    state.update_progress("missing_films", count=len(slugs))
    state.flush_progress()
    state.append_log(f"missing_films: {len(slugs)} slugs to fetch")
    return slugs


async def _phase_film_ratings(state: JobState, supabase: Client, slugs: list[str]) -> None:
    state.set_phase("film_ratings", processed=0, total=len(slugs), current=None, tombstoned=0)
    if not slugs:
        state.flush_progress()
        return

    tombstoned = 0
    for i, slug in enumerate(slugs, start=1):
        _check_cancel(state)
        state.update_progress("film_ratings", current=slug)
        try:
            await letterboxd_throttle.call(scrape_and_upsert_film, supabase, slug)
            state.update_progress("film_ratings", processed=i)
        except ResourceNotFoundError:
            # Slug 404s on Letterboxd (renamed or removed). Insert a tombstone
            # so get_missing_films() stops returning it on subsequent runs.
            # Manual retry: DELETE the Films row.
            await asyncio.to_thread(tombstone_film, supabase, slug)
            tombstoned += 1
            state.append_log(f"film_ratings: {slug} → tombstoned (404)")
            state.update_progress("film_ratings", processed=i, tombstoned=tombstoned)
        except Exception as e:  # noqa: BLE001
            if letterboxd_throttle.is_block_error(e):
                raise JobBlocked("film_ratings", e) from e
            state.add_error("film_ratings", slug, e)
            state.update_progress("film_ratings", processed=i)

    state.flush_progress()
    state.append_log(
        f"film_ratings complete: {len(slugs)} attempted, {tombstoned} tombstoned"
    )


async def _phase_diary_sync(
    state: JobState, supabase: Client, years: list[int]
) -> dict[str, int]:
    """Returns film_slug -> release year as printed in the synced diaries."""
    members = await asyncio.to_thread(fetch_discord_members, supabase)
    pairs = [(m, y) for m in members for y in years]
    state.set_phase(
        "diary_sync", processed=0, total=len(pairs), current=None, entries=0, deleted=0, failed=0
    )
    state.append_log(f"diary_sync: {len(members)} members, years {years}")

    release_years: dict[str, int] = {}
    entries = deleted = failed = 0
    for i, (lbu, year) in enumerate(pairs, start=1):
        _check_cancel(state)
        item = f"{lbu}/{year}"
        state.update_progress("diary_sync", current=item)
        try:
            result = await sync_or_record_failure(supabase, lbu, year)
        except Exception as e:
            if letterboxd_throttle.is_block_error(e):
                raise JobBlocked("diary_sync", e) from e
            raise
        entries += result.entry_count
        deleted += result.deleted
        release_years.update(result.release_years)
        if result.status == "failed":
            failed += 1
        if result.status != "complete":
            state.add_error("diary_sync", item, result.error or result.status)
        state.update_progress(
            "diary_sync", processed=i, entries=entries, deleted=deleted, failed=failed
        )

    state.flush_progress()
    state.append_log(
        f"diary_sync complete: {entries} entries, {deleted} removed, {failed} failed"
    )
    return release_years


async def _phase_release_years(
    state: JobState, supabase: Client, release_years: dict[str, int]
) -> None:
    state.set_phase("release_years", filled=0)
    _check_cancel(state)
    try:
        filled = await asyncio.to_thread(fill_release_years, supabase, release_years)
    except Exception as e:  # noqa: BLE001 — the Letterboxd data is already stored
        state.add_error("release_years", "all", e)
        filled = 0
    state.update_progress("release_years", filled=filled)
    state.flush_progress()
    state.append_log(f"release_years complete: {filled} filled")


async def _phase_tmdb_enrich(
    state: JobState,
    enrich: EnrichConfig | None,
    years: list[int],
    http: httpx.AsyncClient | None,
) -> None:
    if enrich is None:
        state.set_phase("tmdb_enrich", step="skipped")
        state.append_log("tmdb_enrich: skipped (BPDISCORD_URL not set)")
        return
    state.set_phase(
        "tmdb_enrich", year=None, step=None, processed=0, remaining=0, not_on_tmdb=0, failed=0
    )
    processed = not_on_tmdb = failed = 0
    async with open_client(http) as client:
        for year in years:
            skip_ids: list[int] = []
            while True:
                _check_cancel(state)
                try:
                    batch = await post_enrich_batch(client, enrich, year, skip_ids)
                except (httpx.HTTPError, KeyError, TypeError, ValueError) as e:
                    state.add_error("tmdb_enrich", f"year {year}", e)
                    break
                processed += batch.processed
                not_on_tmdb += batch.not_on_tmdb
                for tmdb_id, error in batch.failures:
                    skip_ids.append(tmdb_id)
                    state.add_error("tmdb_enrich", f"tmdb {tmdb_id}", error)
                failed += len(batch.failures)
                state.update_progress(
                    "tmdb_enrich", year=year, step=batch.step, processed=processed,
                    remaining=batch.remaining, not_on_tmdb=not_on_tmdb, failed=failed,
                )
                if batch.step == "done":
                    break
                if batch.processed == 0 and not batch.failures:
                    state.add_error(
                        "tmdb_enrich", f"year {year}", f"no progress in step {batch.step}"
                    )
                    break
    state.flush_progress()
    state.append_log(
        f"tmdb_enrich complete: {processed} processed, {not_on_tmdb} not on TMDB, {failed} failed"
    )


async def run(
    supabase: Client,
    job_id: UUID,
    *,
    table: str,
    lbusername: str | None = None,
    backfill_years: list[int] | None = None,
    today: date | None = None,
    enrich: EnrichConfig | None = None,
    http: httpx.AsyncClient | None = None,
) -> None:
    """Drive the refresh pipeline for one job. Designed to be spawned via
    asyncio.create_task() — never awaited from the request handler.

    Args:
        table: 'refresh_jobs' for the bulk path, 'user_scrape_jobs' for
            per-user. Determines which table JobState reads/writes.
        lbusername: when set, phase 1 scrapes only this user and phase 2
            scopes its missing-films query to that user's UserFilms rows.
            When None, the bulk behavior runs (all Users rows + all
            missing slugs) and adds the diary_sync and release_years phases.
        backfill_years: bulk only; diary years synced on top of the defaults.
        today: fixes the date the default diary years come from (tests).
        enrich: bulk only; where to drive TMDB enrichment. None skips the phase.
        http: client for the enrichment calls (tests); default a new AsyncClient.
    """
    state = JobState(supabase, job_id, table=table)
    log.info(
        "orchestrator starting job %s (table=%s, lbusername=%s)",
        job_id,
        table,
        lbusername or "*",
    )

    try:
        # Defense-in-depth for the bulk path only: the bulk partial unique
        # index is global, so this catches a stale 'running' row that
        # somehow slipped past it. The per-user path's uniqueness is scoped
        # per-username at SQL, so this global check would falsely trip
        # whenever two /fetcher users overlap — skip it there.
        if lbusername is None and state.another_job_running():
            state.fail("another job is already running")
            return

        await _phase_user_scrape(state, supabase, lbusername)
        bulk = lbusername is None
        if bulk:
            today = today or datetime.now(timezone.utc).date()
            years = sorted(set(default_diary_years(today)) | set(backfill_years or ()))
            release_years = await _phase_diary_sync(state, supabase, years)
        slugs = await _phase_missing_films(state, supabase, lbusername)
        await _phase_film_ratings(state, supabase, slugs)
        if bulk:
            await _phase_release_years(state, supabase, release_years)
            await _phase_tmdb_enrich(state, enrich, years, http)

        state.complete()
    except JobCancelled:
        state.mark_cancelled()
    except asyncio.CancelledError:
        await state.fail_on_shutdown()
        raise
    except JobBlocked as b:
        state.fail_blocked(b.phase, b.error)
    except Exception as e:  # noqa: BLE001
        log.exception("orchestrator crashed")
        state.fail(f"{type(e).__name__}: {e}")
