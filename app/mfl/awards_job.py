"""Awards job: insert the season's events and category points from Vulture's hub
calendar, then replace each due event's Wikipedia result rows. bpdiscord scores them."""

from __future__ import annotations

import asyncio
import gzip
import logging
from collections import defaultdict
from collections.abc import Awaitable, Callable
from datetime import date, datetime, timedelta, timezone
from typing import Any
from urllib.parse import urlencode
from uuid import UUID
from zoneinfo import ZoneInfo

import httpx
from supabase import Client

from app.mfl.award_calendar import CalendarEvent, parse_calendar
from app.mfl.award_wikitext import WIKI_PAGES, WikiNominee, parse_award_tables
from app.mfl.snapshot_job import (
    JOBS_TABLE,
    RAW_BUCKET,
    _client,
    _get,
    _raise_if_cancelled,
    _select_all,
)
from app.mfl.vulture_feed import HUB_URL
from app.pipeline.job_state import JobCancelled, JobState

log = logging.getLogger("moviemaestro.mfl.awards_job")

MFL_SEASON = "2026-27"
WIKI_API = "https://en.wikipedia.org/w/api.php"
WIKI_USER_AGENT = "moviemaestro/1.0 (+https://www.thebigpicdiscord.com)"
TIMEOUT_SECONDS = 20.0
FETCH_GAP_SECONDS = 1.0
REFRESH_DAYS = 14
OVERDUE_DAYS = 3
PHASE = "awards"
CALENDAR_ITEM = "calendar"

Event = dict[str, Any]


class WikiError(RuntimeError):
    pass


def _label(name: str, kind: str) -> str:
    return f"{name} ({kind})"


def _season_events(supabase: Client) -> list[Event]:
    return _select_all(
        supabase,
        "mflv_award_events",
        "id,name,kind,announced_on,wiki_page,wiki_revid,results_fetched_at",
        season=MFL_SEASON,
    )


def _drift(event: CalendarEvent, stored: Event, points: dict[str, int]) -> list[str]:
    diffs = []
    if event.announced_on.isoformat() != stored["announced_on"]:
        diffs.append(f"date {event.announced_on} (stored {stored['announced_on']})")
    for cat in event.categories:
        if cat.label not in points:
            diffs.append(f"new category {cat.label!r} {cat.points} pts")
        elif points[cat.label] != cat.points:
            diffs.append(f"{cat.label!r} {cat.points} pts (stored {points[cat.label]})")
    return diffs


def store_calendar(supabase: Client, events: list[CalendarEvent]) -> list[tuple[str, str]]:
    """Insert unseen events with their categories; returns (item, difference) per stored
    event the hub now disagrees with. Stored rows are never updated: Studio owns them."""
    stored = {(e["name"], e["kind"]): e for e in _season_events(supabase)}
    stored_ids = [e["id"] for e in stored.values()]
    points: defaultdict[int, dict[str, int]] = defaultdict(dict)
    if stored_ids:
        cats = (
            supabase.table("mflv_award_categories")
            .select("event_id,label,points")
            .in_("event_id", stored_ids)
            .execute()
            .data
        )
        for c in cats:
            points[c["event_id"]][c["label"]] = c["points"]

    drift: list[tuple[str, str]] = []
    for event in events:
        if (existing := stored.get((event.name, event.kind))) is not None:
            if diffs := _drift(event, existing, points[existing["id"]]):
                drift.append((_label(event.name, event.kind), "; ".join(diffs)))
            continue
        [row] = (
            supabase.table("mflv_award_events")
            .insert(
                {
                    "season": MFL_SEASON,
                    "name": event.name,
                    "kind": event.kind,
                    "announced_on": event.announced_on.isoformat(),
                    "wiki_page": WIKI_PAGES.get(event.name),
                }
            )
            .execute()
            .data
        )
        try:
            supabase.table("mflv_award_categories").insert(
                [{"event_id": row["id"], "label": c.label, "points": c.points} for c in event.categories]
            ).execute()
        except Exception:
            # Stored events are never revisited, so one left without categories would stay so.
            supabase.table("mflv_award_events").delete().eq("id", row["id"]).execute()
            raise
    return drift


def due_events(supabase: Client, today_et: date) -> list[Event]:
    """Past events with a Wikipedia page that are recent or have no Wikipedia rows yet,
    least recently fetched first."""
    with_rows = {
        r["event_id"]
        for r in _select_all(supabase, "mflv_award_results", "id,event_id", source="wikipedia")
    }
    today, since = today_et.isoformat(), (today_et - timedelta(days=REFRESH_DAYS)).isoformat()
    due = [
        e
        for e in _season_events(supabase)
        if e["wiki_page"]
        and e["announced_on"] <= today
        and (e["announced_on"] >= since or e["id"] not in with_rows)
    ]
    return sorted(due, key=lambda e: e.get("results_fetched_at") or "")


def _wiki_url(page: str) -> str:
    query = {
        "action": "parse",
        "page": page,
        "prop": "wikitext|revid",
        "format": "json",
        "formatversion": "2",
        "maxlag": "5",
        "redirects": "1",
    }
    return f"{WIKI_API}?{urlencode(query)}"


async def fetch_wikitext(client: httpx.AsyncClient, page: str) -> tuple[int, str]:
    resp = await _get(client, _wiki_url(page), user_agent=WIKI_USER_AGENT, timeout=TIMEOUT_SECONDS)
    body = resp.json()
    if "error" in body:
        err = body["error"]
        raise WikiError(f"{err.get('code')}: {err.get('info')}")
    return body["parse"]["revid"], body["parse"]["wikitext"]


def store_results(
    supabase: Client, event: Event, revid: int, wikitext: str, rows: list[WikiNominee]
) -> None:
    """Replace the event's Wikipedia rows with this revision's. Manual rows stay. Upsert
    before delete, so a failed write leaves the previous rows and wiki_revid in place."""
    event_id = event["id"]
    supabase.storage.from_(RAW_BUCKET).upload(
        f"wikipedia/{event_id}/{revid}.wikitext.gz",
        gzip.compress(wikitext.encode()),
        {"content-type": "application/gzip", "upsert": "true"},
    )
    supabase.table("mflv_award_results").upsert(
        [
            {
                "event_id": event_id,
                "category": r.category,
                "nominee_text": r.nominee_text,
                "film_title": r.film_title,
                "film_link": r.film_link,
                "is_win": r.is_win,
                "source": "wikipedia",
            }
            for r in rows
        ],
        on_conflict="event_id,source,category,nominee_text",
    ).execute()
    keep = {(r.category, r.nominee_text) for r in rows}
    stale = [
        r["id"]
        for r in _select_all(
            supabase,
            "mflv_award_results",
            "id,category,nominee_text",
            event_id=event_id,
            source="wikipedia",
        )
        if (r["category"], r["nominee_text"]) not in keep
    ]
    if stale:
        supabase.table("mflv_award_results").delete().in_("id", stale).execute()
    supabase.table("mflv_award_events").update(
        {"wiki_revid": revid, "results_fetched_at": datetime.now(timezone.utc).isoformat()}
    ).eq("id", event_id).execute()


async def run(
    supabase: Client,
    job_id: UUID,
    *,
    http: httpx.AsyncClient | None = None,
    today: date | None = None,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> None:
    """Store the hub calendar, then fetch due Wikipedia pages. Spawned as a background
    task; all outcomes land in the mflv_jobs row. A failed event is a job error."""
    state = JobState(supabase, job_id, table=JOBS_TABLE)
    counts = {"events": 0, "categories": 0, "drift": 0, "fetched": 0, "unchanged": 0, "rows": 0}
    today_et = today or datetime.now(ZoneInfo("America/New_York")).date()
    log.info("awards job %s starting", job_id)
    try:
        state.set_phase(PHASE, **counts)
        async with _client(http) as client:
            try:
                calendar = parse_calendar((await _get(client, HUB_URL)).text)
                drift = await asyncio.to_thread(store_calendar, supabase, calendar)
                counts["events"] = len(calendar)
                counts["categories"] = sum(len(e.categories) for e in calendar)
                counts["drift"] = len(drift)
                for item, diff in drift:
                    state.append_log(f"{item}: calendar drift: {diff}")
            except Exception as exc:  # noqa: BLE001
                await asyncio.to_thread(state.add_error, PHASE, CALENDAR_ITEM, exc)
            await asyncio.to_thread(state.update_progress, PHASE, **counts)

            pages: dict[str, tuple[int, str, list[WikiNominee]]] = {}
            calls = 0
            overdue = (today_et - timedelta(days=OVERDUE_DAYS)).isoformat()
            for event in await asyncio.to_thread(due_events, supabase, today_et):
                item, page = _label(event["name"], event["kind"]), event["wiki_page"]
                try:
                    if page not in pages:
                        if calls:
                            await sleep(FETCH_GAP_SECONDS)
                        await asyncio.to_thread(_raise_if_cancelled, state)
                        calls += 1
                        revid, wikitext = await fetch_wikitext(client, page)
                        counts["fetched"] += 1
                        pages[page] = (revid, wikitext, parse_award_tables(wikitext))
                    revid, wikitext, parsed = pages[page]
                    if revid == event.get("wiki_revid"):
                        counts["unchanged"] += 1
                        continue
                    rows = parsed if event["kind"] == "nominations" else [r for r in parsed if r.is_win]
                    if not rows:
                        message = f"no results on revision {revid}"
                        if event["announced_on"] <= overdue:
                            await asyncio.to_thread(state.add_error, PHASE, item, message)
                        else:
                            state.append_log(f"{item}: {message} yet")
                        continue
                    await asyncio.to_thread(store_results, supabase, event, revid, wikitext, rows)
                    counts["rows"] += len(rows)
                except JobCancelled:
                    raise
                except Exception as exc:  # noqa: BLE001
                    await asyncio.to_thread(state.add_error, PHASE, item, exc)
                finally:
                    await asyncio.to_thread(state.update_progress, PHASE, **counts)
        state.flush_progress()
        state.complete()
    except JobCancelled:
        state.mark_cancelled()
    except Exception as exc:  # noqa: BLE001
        log.exception("awards job %s crashed", job_id)
        state.fail(f"{type(exc).__name__}: {exc}")
