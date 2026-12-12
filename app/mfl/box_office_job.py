"""Box Office Mojo job: fetch daily and weekend chart pages, keep each distinct body
raw, and upsert cumulative grosses and weekend No. 1s. bpdiscord derives points."""

from __future__ import annotations

import asyncio
import gzip
import hashlib
import logging
from collections.abc import Awaitable, Callable
from datetime import date, datetime, timedelta
from typing import Any, Literal
from uuid import UUID
from zoneinfo import ZoneInfo

import httpx
from supabase import Client

from app.mfl.bom_pages import BomFormatError, parse_daily, parse_weekend_top
from app.mfl.snapshot_job import BATCH_SIZE, JOBS_TABLE, RAW_BUCKET, _client, _raise_if_cancelled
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
Outcome = Literal["stored", "unchanged", "empty"]


def _weekend_key(sunday: date) -> str:
    year, week, _ = sunday.isocalendar()
    return f"{year}W{week:02d}"


def _weekend_end(key: str) -> date:
    year, week = key.split("W")
    return date.fromisocalendar(int(year), int(week), 7)


def pages_to_fetch(today_et: date, fetched: set[tuple[str, str]]) -> list[Page]:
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


def _fetched_pages(supabase: Client) -> set[tuple[str, str]]:
    pages: set[tuple[str, str]] = set()
    start = 0
    while True:
        rows = (
            supabase.table("mflv_bom_pages")
            .select("id,kind,page_key")
            .order("id")
            .range(start, start + BATCH_SIZE - 1)
            .execute()
            .data
        )
        if not rows:
            return pages
        pages.update((r["kind"], r["page_key"]) for r in rows)
        start += BATCH_SIZE


def _exists(supabase: Client, table: str, **eq: Any) -> bool:
    query = supabase.table(table).select(next(iter(eq)))
    for col, val in eq.items():
        query = query.eq(col, val)
    return bool(query.limit(1).execute().data)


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


def _store_daily(supabase: Client, key: str, body: bytes, content_hash: str) -> tuple[Outcome, int]:
    rows = parse_daily(body.decode("utf-8", errors="replace"))
    if not rows:
        return "empty", 0
    page_id = _insert_page(supabase, "daily", key, body, content_hash)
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
    return "stored", len(rows)


def _store_weekend(
    supabase: Client, key: str, body: bytes, content_hash: str
) -> tuple[Outcome, int]:
    top = parse_weekend_top(body.decode("utf-8", errors="replace"))
    # A release first seen on a weekend chart has no start date yet; a later run retries.
    if top is None or not _exists(supabase, "mflv_bom_releases", release_id=top.release_id):
        return "empty", 0
    page_id = _insert_page(supabase, "weekend", key, body, content_hash)
    supabase.table("mflv_bom_releases").update({"title": top.title}).eq(
        "release_id", top.release_id
    ).execute()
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
    return "stored", 1


def store_page(supabase: Client, kind: Kind, key: str, body: bytes) -> tuple[Outcome, int]:
    """Store one fetched page. Returns the outcome and the fact rows written.
    "empty" stores nothing, so the page is fetched again next run."""
    content_hash = hashlib.sha256(body).hexdigest()
    if _exists(supabase, "mflv_bom_pages", kind=kind, page_key=key, content_hash=content_hash):
        return "unchanged", 0
    store = _store_daily if kind == "daily" else _store_weekend
    return store(supabase, key, body, content_hash)


async def _fetch(client: httpx.AsyncClient, url: str) -> bytes:
    resp = await client.get(
        url, headers={"User-Agent": USER_AGENT}, timeout=TIMEOUT_SECONDS, follow_redirects=True
    )
    if not resp.is_success:
        raise httpx.HTTPStatusError(f"HTTP {resp.status_code}", request=resp.request, response=resp)
    return resp.content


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
        due = pages_to_fetch(today_et, await asyncio.to_thread(_fetched_pages, supabase))
        state.append_log(f"{len(due)} pages due")
        async with _client(http) as client:
            for i, (kind, key) in enumerate(due):
                if i:
                    await sleep(FETCH_GAP_SECONDS)
                _raise_if_cancelled(state)
                try:
                    body = await _fetch(client, _url(kind, key))
                    outcome, rows = await asyncio.to_thread(store_page, supabase, kind, key, body)
                except (httpx.HTTPError, BomFormatError) as exc:
                    state.add_error(PHASE, f"{kind} {key}", exc)
                    continue
                if outcome == "stored":
                    counts["pages"] += 1
                    counts["rows"] += rows
                elif outcome == "unchanged":
                    counts["unchanged"] += 1
                else:
                    state.append_log(f"{kind} {key}: no data yet")
                state.update_progress(PHASE, **counts)
        state.flush_progress()
        state.complete()
    except JobCancelled:
        state.mark_cancelled()
    except Exception as exc:  # noqa: BLE001
        log.exception("box office job %s crashed", job_id)
        state.fail(f"{type(exc).__name__}: {exc}")
