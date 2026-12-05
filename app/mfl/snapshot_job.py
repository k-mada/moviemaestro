"""Vulture leaderboard snapshot job: fetch the feed, keep the raw body, and load the
parsed rows into the mflv_* tables under stable player ids."""

from __future__ import annotations

import asyncio
import gzip
import logging
from collections.abc import AsyncIterator, Iterator, Sequence
from contextlib import AbstractAsyncContextManager, nullcontext
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any, Literal, TypeVar
from uuid import UUID

import httpx
from supabase import Client

from app.mfl.player_matching import KnownPlayer, match_players
from app.mfl.vulture_feed import (
    FEED_URL,
    HUB_URL,
    WAYBACK_CAPTURES,
    FeedFormatError,
    ParsedFeed,
    parse_feed,
    parse_hub_updated_on,
)
from app.pipeline.job_state import JobState

log = logging.getLogger("moviemaestro.mfl.snapshot_job")

JOBS_TABLE = "mflv_jobs"
RAW_BUCKET = "mflv-raw"
BATCH_SIZE = 1000
USER_AGENT = "bpdiscord-moviemaestro (+https://thebigpicdiscord.com)"
TIMEOUT_SECONDS = 30.0

Source = Literal["live", "wayback"]
StoreOutcome = Literal["stored", "duplicate"]

T = TypeVar("T")


@dataclass(frozen=True)
class FetchedFeed:
    raw: bytes
    source: Source
    source_url: str
    captured_at: datetime
    vulture_updated_on: date | None


class FeedFetchError(Exception):
    pass


def _batches(items: Sequence[T]) -> Iterator[Sequence[T]]:
    for start in range(0, len(items), BATCH_SIZE):
        yield items[start : start + BATCH_SIZE]


def _find_snapshot(supabase: Client, content_hash: str) -> dict[str, Any] | None:
    resp = (
        supabase.table("mflv_snapshots")
        .select("id,load_status")
        .eq("content_hash", content_hash)
        .limit(1)
        .execute()
    )
    return resp.data[0] if resp.data else None


def _delete_loading_snapshot(supabase: Client, snapshot_id: int) -> None:
    # Aliases of matched players also point at this snapshot, and that FK does not cascade.
    supabase.table("mflv_snapshot_players").delete().eq("snapshot_id", snapshot_id).execute()
    supabase.table("mflv_player_aliases").delete().eq("first_seen_snapshot_id", snapshot_id).execute()
    supabase.table("mflv_players").delete().eq("first_seen_snapshot_id", snapshot_id).execute()
    supabase.table("mflv_snapshots").delete().eq("id", snapshot_id).execute()


def _load_known_players(supabase: Client) -> list[dict[str, Any]]:
    players: list[dict[str, Any]] = []
    start = 0
    while True:
        page = (
            supabase.table("mflv_players")
            .select("id,display_name,league_name,films,first_seen_snapshot_id")
            .order("id")
            .range(start, start + BATCH_SIZE - 1)
            .execute()
            .data
        )
        players.extend(page)
        if len(page) < BATCH_SIZE:
            return players
        start += BATCH_SIZE


def _insert_new_players(
    supabase: Client, parsed: ParsedFeed, new_rows: list[int], snapshot_id: int
) -> dict[int, int]:
    ids: dict[int, int] = {}
    for chunk in _batches(new_rows):
        payload = [
            {
                "display_name": parsed.rows[i].display_name,
                "league_name": parsed.rows[i].league_name,
                "films": list(parsed.rows[i].films),
                "first_seen_snapshot_id": snapshot_id,
                "last_seen_snapshot_id": snapshot_id,
            }
            for i in chunk
        ]
        inserted = supabase.table("mflv_players").insert(payload).execute().data
        if [r["display_name"] for r in inserted] != [p["display_name"] for p in payload]:
            raise RuntimeError("mflv_players insert did not return rows in request order")
        ids.update((i, r["id"]) for i, r in zip(chunk, inserted))
    return ids


def _store(
    supabase: Client, fetched: FetchedFeed, parsed: ParsedFeed, job_id: str, state: JobState
) -> tuple[StoreOutcome, int | None]:
    existing = _find_snapshot(supabase, parsed.content_hash)
    if existing is not None and existing["load_status"] == "complete":
        return "duplicate", None
    if existing is not None:
        _delete_loading_snapshot(supabase, existing["id"])

    raw_path = f"vulture/{parsed.content_hash}.json.gz"
    supabase.storage.from_(RAW_BUCKET).upload(
        raw_path,
        gzip.compress(parsed.decoded),
        {"content-type": "application/gzip", "upsert": "true"},
    )
    snapshot_id: int = (
        supabase.table("mflv_snapshots")
        .insert(
            {
                "source": fetched.source,
                "source_url": fetched.source_url,
                "captured_at": fetched.captured_at.isoformat(),
                "vulture_updated_on": fetched.vulture_updated_on.isoformat()
                if fetched.vulture_updated_on
                else None,
                "content_hash": parsed.content_hash,
                "raw_path": raw_path,
                "player_count": len(parsed.rows),
                "load_status": "loading",
                "job_id": job_id,
            }
        )
        .execute()
        .data[0]["id"]
    )

    known_rows = {r["id"]: r for r in _load_known_players(supabase)}
    known = [
        KnownPlayer(r["id"], r["display_name"], tuple(sorted(r["films"])))
        for r in known_rows.values()
    ]
    result = match_players(parsed.rows, known)
    for i in result.ambiguous:
        state.add_error("match", parsed.rows[i].display_name, "ambiguous match; created new player")

    new_rows = [i for i, pid in enumerate(result.assignments) if pid is None]
    new_ids = _insert_new_players(supabase, parsed, new_rows, snapshot_id)
    player_ids = [pid if pid is not None else new_ids[i] for i, pid in enumerate(result.assignments)]

    aliases = [
        {
            "player_id": pid,
            "display_name": row.display_name,
            "league_name": row.league_name,
            "first_seen_snapshot_id": snapshot_id,
        }
        for pid, row in zip(player_ids, parsed.rows)
    ]
    for chunk in _batches(aliases):
        supabase.table("mflv_player_aliases").upsert(
            list(chunk), on_conflict="player_id,display_name,league_name", ignore_duplicates=True
        ).execute()

    snapshot_players = [
        {
            "snapshot_id": snapshot_id,
            "player_id": pid,
            "display_name": row.display_name,
            "league_name": row.league_name,
            "score": row.score,
            "ranking": row.ranking,
            "is_vulture_staff": row.is_vulture_staff,
            "is_podcaster": row.is_podcaster,
        }
        for pid, row in zip(player_ids, parsed.rows)
    ]
    for chunk in _batches(snapshot_players):
        supabase.table("mflv_snapshot_players").insert(list(chunk)).execute()

    supabase.table("mflv_snapshots").update({"load_status": "complete"}).eq("id", snapshot_id).execute()

    # Upsert on id carries every NOT NULL column so the INSERT half passes; it never inserts.
    matched = [
        {
            **known_rows[pid],
            "display_name": row.display_name,
            "league_name": row.league_name,
            "last_seen_snapshot_id": snapshot_id,
        }
        for pid, row in zip(result.assignments, parsed.rows)
        if pid is not None
    ]
    for chunk in _batches(matched):
        supabase.table("mflv_players").upsert(list(chunk), on_conflict="id").execute()

    return "stored", snapshot_id


def store_snapshot(
    supabase: Client, fetched: FetchedFeed, job_id: str
) -> tuple[StoreOutcome, int | None]:
    """Store one fetched feed. Returns ("duplicate", None) when a complete snapshot
    already holds this content; replaces a half-loaded one. Raises FeedFormatError."""
    state = JobState(supabase, job_id, table=JOBS_TABLE)
    return _store(supabase, fetched, parse_feed(fetched.raw), job_id, state)


async def _get(client: httpx.AsyncClient, url: str) -> httpx.Response:
    try:
        resp = await client.get(
            url,
            headers={"User-Agent": USER_AGENT},
            timeout=TIMEOUT_SECONDS,
            follow_redirects=True,
        )
    except httpx.HTTPError as exc:
        raise FeedFetchError(f"GET {url} failed: {type(exc).__name__}: {exc}") from exc
    if not resp.is_success:
        raise FeedFetchError(f"GET {url} returned HTTP {resp.status_code}")
    return resp


async def _hub_updated_on(client: httpx.AsyncClient) -> date | None:
    try:
        resp = await _get(client, HUB_URL)
    except FeedFetchError as exc:
        log.warning("hub page fetch failed; vulture_updated_on unknown: %s", exc)
        return None
    updated_on = parse_hub_updated_on(resp.text)
    if updated_on is None:
        log.warning("hub page has no leaderboard update date")
    return updated_on


async def _fetch_feeds(client: httpx.AsyncClient, source: Source) -> AsyncIterator[FetchedFeed]:
    if source == "live":
        resp = await _get(client, FEED_URL)
        captured_at = datetime.now(timezone.utc)
        yield FetchedFeed(resp.content, "live", FEED_URL, captured_at, await _hub_updated_on(client))
        return
    for capture in WAYBACK_CAPTURES:
        resp = await _get(client, capture.url)
        captured_at = datetime.strptime(capture.timestamp, "%Y%m%d%H%M%S").replace(tzinfo=timezone.utc)
        yield FetchedFeed(resp.content, "wayback", capture.url, captured_at, capture.vulture_updated_on)


def _client(http: httpx.AsyncClient | None) -> AbstractAsyncContextManager[httpx.AsyncClient]:
    return nullcontext(http) if http is not None else httpx.AsyncClient()


async def run(
    supabase: Client,
    job_id: UUID,
    *,
    source: Source,
    http: httpx.AsyncClient | None = None,
) -> None:
    """Fetch the live feed (or every Wayback capture) and store each as a snapshot.
    Spawned as a background task; all outcomes land in the mflv_jobs row."""
    state = JobState(supabase, job_id, table=JOBS_TABLE)
    counts = {"stored": 0, "duplicates": 0, "players": 0, "skipped": 0}
    log.info("vulture snapshot job %s starting (source=%s)", job_id, source)
    try:
        state.set_phase("store", **counts)
        async with _client(http) as client:
            async for fetched in _fetch_feeds(client, source):
                parsed = parse_feed(fetched.raw)
                outcome, snapshot_id = await asyncio.to_thread(
                    _store, supabase, fetched, parsed, str(job_id), state
                )
                if outcome == "duplicate":
                    counts["duplicates"] += 1
                    state.append_log(f"{fetched.source_url}: duplicate of a stored snapshot")
                else:
                    counts["stored"] += 1
                    counts["players"] += len(parsed.rows)
                    counts["skipped"] += parsed.skipped
                    state.append_log(f"{fetched.source_url}: stored snapshot {snapshot_id}")
                state.update_progress("store", **counts)
        state.complete()
    except FeedFetchError as exc:
        state.fail(str(exc))
    except FeedFormatError as exc:
        state.fail(f"feed format error: {exc}")
    except Exception as exc:  # noqa: BLE001
        log.exception("vulture snapshot job %s crashed", job_id)
        state.fail(f"{type(exc).__name__}: {exc}")
