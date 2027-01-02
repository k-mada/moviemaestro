"""Scrape one member's Letterboxd diary for a year and sync user_diary_entries.

Letterboxd serves diary HTML only to non-datacenter IPs, so this runs from the
bulk refresh on the local worker and from the local backfill CLI, never on Railway.

Only a `complete` scrape deletes entries the member removed from Letterboxd.
An empty scrape for a member who already has rows that year is recorded as
`suspect_empty` and deletes nothing, so a silent parse failure cannot wipe a
year.
"""

from __future__ import annotations

import asyncio
import logging
import warnings
from dataclasses import dataclass, field
from datetime import date, datetime, timezone

from letterboxdpy.core.exceptions import PrivateRouteError
from letterboxdpy.pages.user_diary import extract_user_diary
from supabase import Client

from app.pipeline import letterboxd_throttle

log = logging.getLogger("moviemaestro.user_diary")

# letterboxdpy warns on every page that runtimes were not fetched; we never want them.
warnings.filterwarnings("ignore", message="Runtime data is missing", category=UserWarning)

# Letterboxd launched in 2011; a diary year before that is a typo.
FIRST_DIARY_YEAR = 2011
PAGE_SIZE = 50
# 100 pages is 5,000 diary entries in one year; past that the page loop is broken.
MAX_PAGES = 100
UPSERT_BATCH = 500
READ_PAGE = 1000


class DiaryFormatError(Exception):
    """A diary page parsed into something the sync cannot trust."""


@dataclass
class DiaryScrape:
    entries: list[dict]
    pages: int
    # film_slug -> release year as printed in the diary, for Films.release_year.
    release_years: dict[str, int] = field(default_factory=dict)
    skipped: int = 0
    # Every viewing id on the pages, parsed or not: a row we failed to parse
    # still exists on Letterboxd, so its stored copy must not be deleted.
    seen_ids: set[int] = field(default_factory=set)


@dataclass
class SyncResult:
    status: str  # complete | failed | suspect_empty
    entry_count: int = 0
    pages: int = 0
    upserted: int = 0
    deleted: int = 0
    skipped: int = 0
    error: str | None = None
    release_years: dict[str, int] = field(default_factory=dict)


def _diary_page(lbusername: str, year: int, page: int) -> dict:
    return extract_user_diary(lbusername, year, page=page)


def _to_row(viewing_id: str, entry: dict, year: int) -> dict | None:
    slug = entry.get("slug")
    watched = (entry.get("date") or "")[:10]
    actions = entry.get("actions") or {}
    try:
        vid = int(viewing_id)
        watched_on = date.fromisoformat(watched)
    except (TypeError, ValueError):
        return None
    if not slug or watched_on.year != year:
        return None
    rating = actions.get("rating")
    if rating is not None and not (0.5 <= rating <= 5):
        rating = None
    return {
        "viewing_id": vid,
        "film_slug": slug,
        "watched_on": watched_on.isoformat(),
        "rating": rating,
        "rewatch": bool(actions.get("rewatched")),
        "has_review": bool(actions.get("reviewed")),
    }


async def scrape_diary_year(lbusername: str, year: int) -> DiaryScrape:
    """Fetch every diary page for `year`, one page per throttled call."""
    rows: dict[int, dict] = {}
    release_years: dict[str, int] = {}
    seen_ids: set[int] = set()
    skipped = 0
    page = 1
    while True:
        data = await letterboxd_throttle.call(_diary_page, lbusername, year, page)
        entries = data.get("entries") or {}
        for viewing_id, entry in entries.items():
            if str(viewing_id).isdigit():
                seen_ids.add(int(viewing_id))
            row = _to_row(viewing_id, entry, year)
            if row is None:
                skipped += 1
                continue
            rows[row["viewing_id"]] = row
            release = entry.get("release")
            if isinstance(release, int):
                release_years[row["film_slug"]] = release
        if len(entries) < PAGE_SIZE:
            break
        page += 1
        if page > MAX_PAGES:
            raise DiaryFormatError(f"more than {MAX_PAGES} diary pages for {year}")
    return DiaryScrape(list(rows.values()), page, release_years, skipped, seen_ids)


def _year_bounds(year: int) -> tuple[str, str]:
    return date(year, 1, 1).isoformat(), date(year + 1, 1, 1).isoformat()


def _existing_viewing_ids(supabase: Client, lbusername: str, year: int) -> set[int]:
    start, end = _year_bounds(year)
    ids: set[int] = set()
    # PostgREST caps a response at 1,000 rows, so page until a short page.
    offset = 0
    while True:
        resp = (
            supabase.table("user_diary_entries")
            .select("viewing_id")
            .eq("lbusername", lbusername)
            .gte("watched_on", start)
            .lt("watched_on", end)
            .order("viewing_id")
            .range(offset, offset + READ_PAGE - 1)
            .execute()
        )
        rows = resp.data or []
        ids.update(r["viewing_id"] for r in rows)
        if len(rows) < READ_PAGE:
            return ids
        offset += READ_PAGE


def record_sync(supabase: Client, lbusername: str, year: int, result: SyncResult) -> None:
    supabase.table("user_diary_syncs").upsert(
        {
            "lbusername": lbusername,
            "year": year,
            "status": result.status,
            "entry_count": result.entry_count,
            "pages": result.pages,
            "scraped_at": datetime.now(timezone.utc).isoformat(),
            "error": result.error,
        },
        on_conflict="lbusername,year",
    ).execute()


async def sync_member_year(
    supabase: Client, lbusername: str, year: int, *, dry_run: bool = False
) -> SyncResult:
    """Scrape and store one member's diary year, then record the outcome.

    A Letterboxd block propagates (it is IP-wide, so the caller should stop);
    any other scrape failure is recorded as `failed` and returned.
    """
    try:
        scrape = await scrape_diary_year(lbusername, year)
    except Exception as e:  # noqa: BLE001 — classify, record, continue
        if letterboxd_throttle.is_block_error(e):
            raise
        reason = "private profile" if isinstance(e, PrivateRouteError) else f"{type(e).__name__}: {e}"
        result = SyncResult(status="failed", error=reason)
        if not dry_run:
            await asyncio.to_thread(record_sync, supabase, lbusername, year, result)
        return result
    return await asyncio.to_thread(_store, supabase, lbusername, year, scrape, dry_run)


def _store(
    supabase: Client, lbusername: str, year: int, scrape: DiaryScrape, dry_run: bool
) -> SyncResult:
    existing = _existing_viewing_ids(supabase, lbusername, year)
    result = SyncResult(
        status="complete",
        entry_count=len(scrape.entries),
        pages=scrape.pages,
        skipped=scrape.skipped,
        release_years=scrape.release_years,
    )
    if not scrape.entries and existing:
        result.status = "suspect_empty"
        result.error = f"scrape returned no entries; {len(existing)} stored entries kept"

    stale = sorted(existing - scrape.seen_ids) if result.status == "complete" else []
    result.upserted = len(scrape.entries)
    result.deleted = len(stale)
    if dry_run:
        return result

    now = datetime.now(timezone.utc).isoformat()
    rows = [{**r, "lbusername": lbusername, "updated_at": now} for r in scrape.entries]
    for i in range(0, len(rows), UPSERT_BATCH):
        supabase.table("user_diary_entries").upsert(
            rows[i : i + UPSERT_BATCH], on_conflict="viewing_id"
        ).execute()
    for i in range(0, len(stale), UPSERT_BATCH):
        supabase.table("user_diary_entries").delete().in_(
            "viewing_id", stale[i : i + UPSERT_BATCH]
        ).execute()
    record_sync(supabase, lbusername, year, result)
    return result


async def sync_or_record_failure(
    supabase: Client, lbusername: str, year: int, *, dry_run: bool = False
) -> SyncResult:
    """sync_member_year, but a DB error on one member is recorded as `failed` and
    returned so the caller can move on; a Letterboxd block still propagates."""
    try:
        return await sync_member_year(supabase, lbusername, year, dry_run=dry_run)
    except Exception as e:  # noqa: BLE001 — record + continue
        if letterboxd_throttle.is_block_error(e):
            raise
        result = SyncResult(status="failed", error=f"{type(e).__name__}: {e}")
        if not dry_run:
            try:
                await asyncio.to_thread(record_sync, supabase, lbusername, year, result)
            except Exception:  # noqa: BLE001 — the failure is still in the result
                log.exception("could not record the failed sync for %s", lbusername)
        return result


def default_diary_years(today: date) -> list[int]:
    """The current year, plus the previous one in January, so entries logged late for
    December are still picked up."""
    if today.month == 1:
        return [today.year - 1, today.year]
    return [today.year]
