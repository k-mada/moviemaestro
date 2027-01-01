"""Vulture leaderboard snapshot job: fetch the feed, keep the raw body, and load the
parsed rows into the mflv_* tables under stable player ids."""

from __future__ import annotations

import asyncio
import gzip
import logging
from collections.abc import Iterator, Sequence
from contextlib import AbstractAsyncContextManager, nullcontext
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any, Literal, TypeVar
from uuid import UUID

import httpx
from supabase import Client

from app.mfl.film_solve import SolveRejected, solve_film_points
from app.mfl.player_matching import KnownPlayer, match_players
from app.mfl.vulture_feed import (
    FEED_URL,
    HUB_URL,
    FeedFormatError,
    FeedRow,
    ParsedFeed,
    parse_feed,
    parse_hub_updated_on,
)
from app.pipeline.job_state import JobCancelled, JobState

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


def _raise_if_cancelled(state: JobState) -> None:
    if state.should_stop():
        raise JobCancelled()


def _checkpoint(state: JobState) -> None:
    """Batch boundary: stop if an admin cancelled, else heartbeat the job row so
    bpdiscord does not read a long store as a stalled worker."""
    _raise_if_cancelled(state)
    state.update_progress("store")


def _find_snapshot(supabase: Client, content_hash: str) -> dict[str, Any] | None:
    resp = (
        supabase.table("mflv_snapshots")
        .select("id,load_status,vulture_updated_on,solved_at,solve_error")
        .eq("content_hash", content_hash)
        .limit(1)
        .execute()
    )
    return resp.data[0] if resp.data else None


def _select_all(supabase: Client, table: str, cols: str, **eq: Any) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    start = 0
    while True:
        query = supabase.table(table).select(cols)
        for col, val in eq.items():
            query = query.eq(col, val)
        page = query.order("id").range(start, start + BATCH_SIZE - 1).execute().data
        if not page:
            return rows
        rows.extend(page)
        start += BATCH_SIZE


def _delete_loading_snapshots(supabase: Client) -> None:
    for snap in _select_all(supabase, "mflv_snapshots", "id", load_status="loading"):
        snapshot_id = snap["id"]
        supabase.table("mflv_snapshot_players").delete().eq("snapshot_id", snapshot_id).execute()
        # Aliases of matched players also point at this snapshot, and that FK does not cascade.
        supabase.table("mflv_player_aliases").delete().eq("first_seen_snapshot_id", snapshot_id).execute()
        supabase.table("mflv_players").delete().eq("first_seen_snapshot_id", snapshot_id).execute()
        supabase.table("mflv_snapshots").delete().eq("id", snapshot_id).execute()


def _matched_updates(
    known_rows: dict[int, dict[str, Any]],
    assignments: Sequence[int | None],
    rows: Sequence[FeedRow],
    snapshot_id: int,
    captured_at: datetime,
    snapshot_times: dict[int, datetime],
) -> list[dict[str, Any]]:
    """Captures can load out of order: the current name and league follow the latest
    capture, and first_seen follows the earliest."""
    updates = []
    for pid, row in zip(assignments, rows):
        if pid is None:
            continue
        current = known_rows[pid]
        last_seen_at = snapshot_times.get(current["last_seen_snapshot_id"])
        first_seen_at = snapshot_times.get(current["first_seen_snapshot_id"])
        update = dict(current)
        if last_seen_at is None or captured_at > last_seen_at:
            update.update(
                display_name=row.display_name,
                league_name=row.league_name,
                last_seen_snapshot_id=snapshot_id,
            )
        if first_seen_at is None or captured_at < first_seen_at:
            update["first_seen_snapshot_id"] = snapshot_id
        if update != current:
            updates.append(update)
    return updates


def _insert_new_players(
    supabase: Client, parsed: ParsedFeed, new_rows: list[int], snapshot_id: int, state: JobState
) -> dict[int, int]:
    ids: dict[int, int] = {}
    for chunk in _batches(new_rows):
        _checkpoint(state)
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


def _refresh_duplicate(supabase: Client, existing: dict[str, Any], fetched: FetchedFeed) -> None:
    """The hub page can update after the feed, so the hub date only moves forward."""
    update: dict[str, Any] = {"last_seen_at": fetched.captured_at.isoformat()}
    stored_on = existing["vulture_updated_on"]
    fetched_on = fetched.vulture_updated_on
    if fetched_on and (stored_on is None or fetched_on > date.fromisoformat(stored_on)):
        update["vulture_updated_on"] = fetched_on.isoformat()
    supabase.table("mflv_snapshots").update(update).eq("id", existing["id"]).execute()


def _store(
    supabase: Client, fetched: FetchedFeed, parsed: ParsedFeed, job_id: str, state: JobState
) -> tuple[StoreOutcome, int, bool]:
    """Returns the outcome, the snapshot id, and whether that snapshot still needs a solve."""
    _checkpoint(state)
    existing = _find_snapshot(supabase, parsed.content_hash)
    if existing is not None and existing["load_status"] == "complete":
        _refresh_duplicate(supabase, existing, fetched)
        needs_solve = not (existing.get("solved_at") or existing.get("solve_error"))
        return "duplicate", existing["id"], needs_solve
    _delete_loading_snapshots(supabase)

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
                "last_seen_at": fetched.captured_at.isoformat(),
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

    known_rows = {
        r["id"]: r
        for r in _select_all(
            supabase,
            "mflv_players",
            "id,display_name,league_name,films,first_seen_snapshot_id,last_seen_snapshot_id",
        )
    }
    known = [
        KnownPlayer(r["id"], r["display_name"], tuple(sorted(r["films"])))
        for r in known_rows.values()
    ]
    result = match_players(parsed.rows, known)
    if result.ambiguous:
        names = [parsed.rows[i].display_name for i in result.ambiguous]
        more = f" (+{len(names) - 20} more)" if len(names) > 20 else ""
        state.add_error(
            "match",
            "ambiguous rows",
            f"{len(names)} ambiguous matches; created new players for: {', '.join(names[:20])}{more}",
        )

    new_rows = [i for i, pid in enumerate(result.assignments) if pid is None]
    new_ids = _insert_new_players(supabase, parsed, new_rows, snapshot_id, state)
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
        _checkpoint(state)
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
        _checkpoint(state)
        supabase.table("mflv_snapshot_players").insert(list(chunk)).execute()

    _checkpoint(state)
    supabase.table("mflv_snapshots").update({"load_status": "complete"}).eq("id", snapshot_id).execute()

    snapshot_times = {
        r["id"]: datetime.fromisoformat(r["captured_at"])
        for r in _select_all(supabase, "mflv_snapshots", "id,captured_at", load_status="complete")
    }
    matched = _matched_updates(
        known_rows, result.assignments, parsed.rows, snapshot_id, fetched.captured_at, snapshot_times
    )
    # Upsert on id carries every NOT NULL column so the INSERT half passes; it never inserts.
    for chunk in _batches(matched):
        _checkpoint(state)
        supabase.table("mflv_players").upsert(list(chunk), on_conflict="id").execute()

    return "stored", snapshot_id, True


def _solve(supabase: Client, snapshot_id: int, rows: Sequence[FeedRow], state: JobState) -> bool:
    """Write per-film points for a snapshot. A rejected solve is recorded on the
    snapshot and the job, does not fail the job, and returns False."""
    try:
        points = solve_film_points(rows)
    except SolveRejected as exc:
        supabase.table("mflv_snapshots").update({"solve_error": str(exc)}).eq("id", snapshot_id).execute()
        state.add_error("solve", f"snapshot {snapshot_id}", exc)
        return False
    payload = [
        {"snapshot_id": snapshot_id, "vulture_title": title, "points": value}
        for title, value in points.items()
    ]
    for chunk in _batches(payload):
        _checkpoint(state)
        supabase.table("mflv_snapshot_film_points").upsert(
            list(chunk), on_conflict="snapshot_id,vulture_title"
        ).execute()
    supabase.table("mflv_snapshots").update(
        {"solved_at": datetime.now(timezone.utc).isoformat()}
    ).eq("id", snapshot_id).execute()
    return True


def store_snapshot(
    supabase: Client, fetched: FetchedFeed, job_id: str
) -> tuple[StoreOutcome, int]:
    """Store one fetched feed and return its snapshot id. A complete snapshot that
    already holds this content is "duplicate": its last_seen_at moves to this fetch.
    Deletes every half-loaded snapshot first, which is safe because at most one
    snapshot job runs at a time. Raises FeedFormatError, and JobCancelled when the
    job row is cancelled at a batch boundary."""
    state = JobState(supabase, job_id, table=JOBS_TABLE)
    outcome, snapshot_id, _ = _store(supabase, fetched, parse_feed(fetched.raw), job_id, state)
    return outcome, snapshot_id


async def _get(
    client: httpx.AsyncClient,
    url: str,
    *,
    user_agent: str = USER_AGENT,
    timeout: float = TIMEOUT_SECONDS,
) -> httpx.Response:
    try:
        resp = await client.get(
            url,
            headers={"User-Agent": user_agent},
            timeout=timeout,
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


async def _fetch_live(client: httpx.AsyncClient) -> FetchedFeed:
    resp = await _get(client, FEED_URL)
    captured_at = datetime.now(timezone.utc)
    return FetchedFeed(resp.content, "live", FEED_URL, captured_at, await _hub_updated_on(client))


def _client(http: httpx.AsyncClient | None) -> AbstractAsyncContextManager[httpx.AsyncClient]:
    return nullcontext(http) if http is not None else httpx.AsyncClient()


async def run(
    supabase: Client,
    job_id: UUID,
    *,
    http: httpx.AsyncClient | None = None,
) -> None:
    """Fetch the live feed and store it as a snapshot. Spawned as a background task;
    all outcomes land in the mflv_jobs row."""
    state = JobState(supabase, job_id, table=JOBS_TABLE)
    counts = {"stored": 0, "duplicates": 0, "players": 0, "skipped": 0, "solved": 0}
    log.info("vulture snapshot job %s starting", job_id)
    try:
        state.set_phase("store", **counts)
        _raise_if_cancelled(state)
        async with _client(http) as client:
            fetched = await _fetch_live(client)
            _raise_if_cancelled(state)
            parsed = await asyncio.to_thread(parse_feed, fetched.raw)
            outcome, snapshot_id, needs_solve = await asyncio.to_thread(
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
            if needs_solve and await asyncio.to_thread(
                _solve, supabase, snapshot_id, parsed.rows, state
            ):
                counts["solved"] += 1
                state.append_log(f"solved film points for snapshot {snapshot_id}")
            state.update_progress("store", **counts)
        state.complete()
    except JobCancelled:
        state.mark_cancelled()
    except asyncio.CancelledError:
        await state.fail_on_shutdown()
        raise
    except FeedFetchError as exc:
        state.fail(str(exc))
    except FeedFormatError as exc:
        state.fail(f"feed format error: {exc}")
    except Exception as exc:  # noqa: BLE001
        log.exception("vulture snapshot job %s crashed", job_id)
        state.fail(f"{type(exc).__name__}: {exc}")
