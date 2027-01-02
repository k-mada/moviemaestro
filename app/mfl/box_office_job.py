"""Box Office Mojo job: fetch daily and weekend chart pages, keep each distinct body
raw, and upsert cumulative grosses and weekend No. 1s. bpdiscord derives points."""

from __future__ import annotations

import asyncio
import gzip
import hashlib
import logging
from collections.abc import Awaitable, Callable
from datetime import date, datetime, timedelta
from typing import Literal
from uuid import UUID
from zoneinfo import ZoneInfo

import httpx
from supabase import Client

from app.http import open_client
from app.mfl.bom_pages import DailyRow, WeekendTop, parse_daily, parse_weekend_top
from app.mfl.snapshot_job import (
    JOBS_TABLE,
    RAW_BUCKET,
    _get,
    _raise_if_cancelled,
    _select_all,
)
from app.pipeline.job_state import JobCancelled, JobState

log = logging.getLogger("moviemaestro.mfl.box_office_job")

MFL_SEASON_START = date(2026, 10, 2)
BOM_BASE = "https://www.boxofficemojo.com"
USER_AGENT = "Mozilla/5.0 (compatible; moviemaestro/1.0; +https://www.thebigpicdiscord.com)"
TIMEOUT_SECONDS = 20.0
FETCH_GAP_SECONDS = 1.0
MAX_PAGES = 120
REFRESH_DAYS = 7
REFRESH_WEEKENDS = 2
PHASE = "box_office"

Kind = Literal["daily", "weekend"]
Page = tuple[Kind, str]
Outcome = Literal["stored", "unchanged", "empty", "unknown_release"]
Seen = set[tuple[str, str, str]]


def _weekend_key(sunday: date) -> str:
    """BOM numbers weekends by their Friday's week of its calendar year: Jan 1-7 is W01,
    so Fri Dec 31 2021 is 2021W53 and Fri Jan 1 2027 is 2027W01. Not ISO weeks."""
    friday = sunday - timedelta(days=2)
    return f"{friday.year}W{(friday.timetuple().tm_yday - 1) // 7 + 1:02d}"


def _weekend_end(key: str) -> date:
    year, week = (int(part) for part in key.split("W"))
    jan_1 = date(year, 1, 1)
    first_friday = jan_1 + timedelta(days=(4 - jan_1.weekday()) % 7)
    return first_friday + timedelta(weeks=week - 1, days=2)


def pages_to_fetch(today_et: date, fetched: set[Page]) -> list[Page]:
    """Unfetched pages since the season start plus the most recent ones, which BOM
    revises after its estimates. Daily pages first: weekends need their releases."""
    last = today_et - timedelta(days=1)
    days = [MFL_SEASON_START + timedelta(n) for n in range((last - MFL_SEASON_START).days + 1)]
    daily = [("daily", d.isoformat()) for d in days]
    weekend = [("weekend", _weekend_key(d)) for d in days if d.weekday() == 6]

    def pick(pages: list[Page], refresh: int) -> list[Page]:
        recent = set(pages[-refresh:])
        return [p for p in pages if p not in fetched or p in recent]

    return (pick(daily, REFRESH_DAYS) + pick(weekend, REFRESH_WEEKENDS))[:MAX_PAGES]


def _url(kind: Kind, key: str) -> str:
    return f"{BOM_BASE}/{'date' if kind == 'daily' else 'weekend'}/{key}/"


def _seen_pages(supabase: Client) -> Seen:
    rows = _select_all(supabase, "mflv_bom_pages", "id,kind,page_key,content_hash")
    return {(r["kind"], r["page_key"], r["content_hash"]) for r in rows}


def _insert_page(supabase: Client, kind: Kind, key: str, body: bytes, content_hash: str) -> int:
    raw_path = f"bom/{kind}/{key}/{content_hash}.html.gz"
    supabase.storage.from_(RAW_BUCKET).upload(
        raw_path, gzip.compress(body), {"content-type": "application/gzip", "upsert": "true"}
    )
    return (
        supabase.table("mflv_bom_pages")
        .insert(
            {
                "kind": kind,
                "page_key": key,
                "url": _url(kind, key),
                "content_hash": content_hash,
                "raw_path": raw_path,
            }
        )
        .execute()
        .data[0]["id"]
    )


def _write_daily(supabase: Client, key: str, rows: list[DailyRow], page_id: int) -> int:
    on = date.fromisoformat(key)
    supabase.table("mflv_bom_releases").upsert(
        [
            {
                "release_id": r.release_id,
                "title": r.title,
                "release_start": (on - timedelta(days=r.days - 1)).isoformat(),
            }
            for r in rows
        ],
        on_conflict="release_id",
    ).execute()
    supabase.table("mflv_box_office").upsert(
        [
            {
                "release_id": r.release_id,
                "date": key,
                "gross_to_date": r.gross_to_date,
                "is_estimate": r.is_estimate,
                "page_id": page_id,
            }
            for r in rows
        ],
        on_conflict="release_id,date",
    ).execute()
    return len(rows)


def _write_weekend(supabase: Client, key: str, top: WeekendTop, page_id: int) -> int:
    supabase.table("mflv_box_office_weekends").upsert(
        {
            "weekend_end": _weekend_end(key).isoformat(),
            "release_id": top.release_id,
            "weekend_gross": top.weekend_gross,
            "is_estimate": top.is_estimate,
            "page_id": page_id,
        },
        on_conflict="weekend_end",
    ).execute()
    return 1


def _rename_release(supabase: Client, top: WeekendTop) -> bool:
    return bool(
        supabase.table("mflv_bom_releases")
        .update({"title": top.title})
        .eq("release_id", top.release_id)
        .execute()
        .data
    )


def store_page(
    supabase: Client, kind: Kind, key: str, body: bytes, seen: Seen
) -> tuple[Outcome, int]:
    """Store one fetched page. Returns the outcome and the fact rows written.
    "empty" and "unknown_release" store nothing, so the next run fetches the page again.
    The hash covers the parsed chart: BOM's HTML changes per request."""
    html = body.decode("utf-8", errors="replace")
    parsed = parse_daily(html) if kind == "daily" else parse_weekend_top(html)
    if not parsed:
        return "empty", 0
    content_hash = hashlib.sha256(repr(parsed).encode()).hexdigest()
    if (kind, key, content_hash) in seen:
        return "unchanged", 0
    # A release first seen on a weekend chart has no start date yet; a later run retries.
    if isinstance(parsed, WeekendTop) and not _rename_release(supabase, parsed):
        return "unknown_release", 0
    page_id = _insert_page(supabase, kind, key, body, content_hash)
    try:
        if isinstance(parsed, WeekendTop):
            return "stored", _write_weekend(supabase, key, parsed, page_id)
        return "stored", _write_daily(supabase, key, parsed, page_id)
    except Exception:
        # Without its facts the page row would mark this chart as already stored.
        supabase.table("mflv_bom_pages").delete().eq("id", page_id).execute()
        raise


async def run(
    supabase: Client,
    job_id: UUID,
    *,
    http: httpx.AsyncClient | None = None,
    today: date | None = None,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> None:
    """Fetch and store due BOM pages. Spawned as a background task; all outcomes
    land in the mflv_jobs row. A failed page is a job error, not a job failure."""
    state = JobState(supabase, job_id, table=JOBS_TABLE)
    counts = {"pages": 0, "unchanged": 0, "rows": 0}
    today_et = today or datetime.now(ZoneInfo("America/New_York")).date()
    log.info("box office job %s starting", job_id)
    try:
        state.set_phase(PHASE, **counts)
        seen = await asyncio.to_thread(_seen_pages, supabase)
        due = pages_to_fetch(today_et, {(kind, key) for kind, key, _ in seen})
        state.append_log(f"{len(due)} pages due")
        async with open_client(http) as client:
            for i, (kind, key) in enumerate(due):
                if i:
                    await sleep(FETCH_GAP_SECONDS)
                await asyncio.to_thread(_raise_if_cancelled, state)
                item = f"{kind} {key}"
                try:
                    resp = await _get(
                        client, _url(kind, key), user_agent=USER_AGENT, timeout=TIMEOUT_SECONDS
                    )
                    outcome, rows = await asyncio.to_thread(
                        store_page, supabase, kind, key, resp.content, seen
                    )
                except Exception as exc:  # noqa: BLE001
                    await asyncio.to_thread(state.add_error, PHASE, item, exc)
                    continue
                if outcome == "stored":
                    counts["pages"] += 1
                    counts["rows"] += rows
                elif outcome == "unchanged":
                    counts["unchanged"] += 1
                elif outcome == "unknown_release":
                    await asyncio.to_thread(
                        state.add_error, PHASE, item, "No. 1 release not on a daily chart yet"
                    )
                else:
                    state.append_log(f"{item}: no data yet")
                await asyncio.to_thread(state.update_progress, PHASE, **counts)
        state.flush_progress()
        state.complete()
    except JobCancelled:
        state.mark_cancelled()
    except asyncio.CancelledError:
        await state.fail_on_shutdown()
        raise
    except Exception as exc:  # noqa: BLE001
        log.exception("box office job %s crashed", job_id)
        state.fail(f"{type(exc).__name__}: {exc}")
