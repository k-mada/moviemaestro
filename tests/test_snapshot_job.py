"""Tests for the Vulture snapshot job (app/mfl/snapshot_job.py)."""

from __future__ import annotations

import gzip
import hashlib
import json
from dataclasses import replace
from datetime import date, datetime, timezone
from pathlib import Path
from uuid import UUID

import httpx

from app.mfl import snapshot_job
from app.mfl.snapshot_job import FetchedFeed, store_snapshot
from app.mfl.film_solve import SolveRejected
from app.mfl.vulture_feed import FEED_URL, HUB_URL, parse_feed
from app.pipeline import job_state
from tests.fakes import FakeSupabase

SAMPLE = (Path(__file__).parent / "fixtures" / "vulture_feed_sample.json").read_bytes()
SAMPLE_HASH = hashlib.sha256(SAMPLE).hexdigest()
SAMPLE_ROWS = json.loads(SAMPLE)
PARSED = parse_feed(SAMPLE)
N = len(PARSED.rows)
SAMPLE_TITLES = {t for r in PARSED.rows for t in r.films}
HUB_HTML = "<h2>Leaderboard</h2><p>Updated December 1, 2026</p>"
JOB = UUID("11111111-2222-3333-4444-555555555555")
JOB_2 = UUID("66666666-7777-8888-9999-000000000000")


def _sb(*job_ids: UUID) -> FakeSupabase:
    sb = FakeSupabase()
    for job_id in job_ids:
        sb.insert_refresh_job(job_id, table="mflv_jobs")
    return sb


def _client(routes: dict[str, httpx.Response]) -> httpx.AsyncClient:
    def handler(request: httpx.Request) -> httpx.Response:
        return routes.get(str(request.url), httpx.Response(404))

    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


def _live_client(feed: httpx.Response | None = None) -> httpx.AsyncClient:
    return _client(
        {
            FEED_URL: feed or httpx.Response(200, content=SAMPLE),
            HUB_URL: httpx.Response(200, text=HUB_HTML),
        }
    )


DEC_1 = datetime(2026, 12, 1, tzinfo=timezone.utc)
DEC_2 = datetime(2026, 12, 2, tzinfo=timezone.utc)
OLDER = "2026-11-01T00:00:00+00:00"


def _fetched(rows: list[dict], captured_at: datetime = DEC_1) -> FetchedFeed:
    return FetchedFeed(
        raw=json.dumps(rows).encode(),
        source="live",
        source_url=FEED_URL,
        captured_at=captured_at,
        vulture_updated_on=None,
    )


def _rows(sb: FakeSupabase, table: str) -> list[dict]:
    return sb.tables.get(table, [])


def _assert_no_dangling(sb: FakeSupabase) -> None:
    """The fake has no FKs; check every mflv reference resolves, as Postgres would."""
    snapshots = {s["id"] for s in _rows(sb, "mflv_snapshots")}
    players = {p["id"] for p in _rows(sb, "mflv_players")}
    for p in _rows(sb, "mflv_players"):
        assert {p["first_seen_snapshot_id"], p["last_seen_snapshot_id"]} <= snapshots, p
    for a in _rows(sb, "mflv_player_aliases"):
        assert a["player_id"] in players and a["first_seen_snapshot_id"] in snapshots, a
    for sp in _rows(sb, "mflv_snapshot_players"):
        assert sp["player_id"] in players and sp["snapshot_id"] in snapshots, sp


class _CrashBeforeComplete(Exception):
    pass


class _Crashy:
    def __init__(self, sb: FakeSupabase) -> None:
        self.sb, self.storage = sb, sb.storage

    def table(self, name: str):
        table = self.sb.table(name)
        if name == "mflv_snapshots":
            update = table.update

            def crash_on_complete(payload):
                if payload == {"load_status": "complete"}:
                    raise _CrashBeforeComplete()
                return update(payload)

            table.update = crash_on_complete
        return table


async def test_stores_snapshot_players_and_raw():
    sb = _sb(JOB)

    await snapshot_job.run(sb, JOB, http=_live_client())

    assert [u["path"] for u in sb.uploads] == [f"vulture/{SAMPLE_HASH}.json.gz"]
    assert sb.uploads[0]["bucket"] == "mflv-raw"
    assert gzip.decompress(sb.uploads[0]["data"]) == SAMPLE

    [snap] = _rows(sb, "mflv_snapshots")
    assert snap["load_status"] == "complete"
    assert snap["content_hash"] == SAMPLE_HASH
    assert snap["source"] == "live"
    assert snap["source_url"] == FEED_URL
    assert snap["vulture_updated_on"] == "2026-12-01"
    assert snap["player_count"] == N
    assert snap["raw_path"] == f"vulture/{SAMPLE_HASH}.json.gz"
    assert snap["job_id"] == str(JOB)

    players = _rows(sb, "mflv_snapshot_players")
    assert len(players) == N
    assert {p["display_name"] for p in players} == {r.display_name for r in PARSED.rows}
    assert all(p["snapshot_id"] == snap["id"] for p in players)
    assert len(_rows(sb, "mflv_players")) == N
    assert len(_rows(sb, "mflv_player_aliases")) == N

    job = sb.get_refresh_job(JOB, table="mflv_jobs")
    assert job["status"] == "completed"
    assert job["progress"]["store"] == {
        "stored": 1,
        "duplicates": 0,
        "players": N,
        "skipped": PARSED.skipped,
        "solved": 1,
    }
    _assert_no_dangling(sb)


async def test_hub_failure_is_not_fatal():
    sb = _sb(JOB)
    client = _client({FEED_URL: httpx.Response(200, content=SAMPLE), HUB_URL: httpx.Response(500)})

    await snapshot_job.run(sb, JOB, http=client)

    [snap] = _rows(sb, "mflv_snapshots")
    assert snap["vulture_updated_on"] is None
    assert sb.get_refresh_job(JOB, table="mflv_jobs")["status"] == "completed"


async def test_second_identical_fetch_is_duplicate():
    sb = _sb(JOB, JOB_2)

    await snapshot_job.run(sb, JOB, http=_live_client())
    await snapshot_job.run(sb, JOB_2, http=_live_client())

    assert len(_rows(sb, "mflv_snapshots")) == 1
    assert len(sb.uploads) == 1
    assert len(_rows(sb, "mflv_snapshot_players")) == N
    job = sb.get_refresh_job(JOB_2, table="mflv_jobs")
    assert job["status"] == "completed"
    assert job["progress"]["store"]["duplicates"] == 1
    assert job["progress"]["store"]["stored"] == 0
    _assert_no_dangling(sb)


def test_duplicate_bumps_last_seen_at():
    sb = _sb(JOB)
    rows = SAMPLE_ROWS[:3]
    _, snapshot_id = store_snapshot(sb, _fetched(rows, DEC_1), str(JOB))

    outcome, dup_id = store_snapshot(sb, _fetched(rows, DEC_2), str(JOB))

    [snap] = _rows(sb, "mflv_snapshots")
    assert (outcome, dup_id) == ("duplicate", snapshot_id)
    assert snap["last_seen_at"] == DEC_2.isoformat()
    assert snap["captured_at"] == DEC_1.isoformat()


def test_duplicate_moves_vulture_updated_on_forward():
    sb = _sb(JOB)
    rows = SAMPLE_ROWS[:3]
    first = replace(_fetched(rows, DEC_1), vulture_updated_on=date(2026, 12, 3))
    store_snapshot(sb, first, str(JOB))

    for fetched_on, expected in [
        (date(2026, 12, 4), "2026-12-04"),
        (None, "2026-12-04"),
        (date(2026, 12, 2), "2026-12-04"),
    ]:
        store_snapshot(sb, replace(first, captured_at=DEC_2, vulture_updated_on=fetched_on), str(JOB))
        [snap] = _rows(sb, "mflv_snapshots")
        assert snap["vulture_updated_on"] == expected, fetched_on


async def test_loading_snapshot_is_replaced_on_retry():
    sb = _sb(JOB)
    first = SAMPLE_ROWS[0]
    films = list(PARSED.rows[0].films)
    sb.tables["mflv_snapshots"] = [
        {"id": 1, "content_hash": "older", "load_status": "complete", "captured_at": OLDER},
        {"id": 2, "content_hash": SAMPLE_HASH, "load_status": "loading", "captured_at": OLDER},
    ]
    sb.tables["mflv_players"] = [
        {"id": 10, "display_name": "old name", "league_name": None, "films": films,
         "first_seen_snapshot_id": 1, "last_seen_snapshot_id": 1},
        {"id": 11, "display_name": "orphan", "league_name": None, "films": ["x"],
         "first_seen_snapshot_id": 2, "last_seen_snapshot_id": 2},
    ]
    sb.tables["mflv_player_aliases"] = [
        {"player_id": 10, "display_name": "old name", "league_name": None, "first_seen_snapshot_id": 1},
        {"player_id": 10, "display_name": first["displayName"], "league_name": first["leagueName"],
         "first_seen_snapshot_id": 2},
        {"player_id": 11, "display_name": "orphan", "league_name": None, "first_seen_snapshot_id": 2},
    ]
    sb.tables["mflv_snapshot_players"] = [
        {"snapshot_id": 2, "player_id": 10, "display_name": first["displayName"], "score": 0},
        {"snapshot_id": 2, "player_id": 11, "display_name": "orphan", "score": 0},
    ]

    await snapshot_job.run(sb, JOB, http=_live_client())

    snaps = _rows(sb, "mflv_snapshots")
    assert [s["id"] for s in snaps if s["content_hash"] == SAMPLE_HASH] == [3]
    assert snaps[-1]["load_status"] == "complete"
    referencing_2 = [
        (table, r)
        for table in ("mflv_players", "mflv_player_aliases", "mflv_snapshot_players")
        for r in _rows(sb, table)
        if 2 in (r.get("snapshot_id"), r.get("first_seen_snapshot_id"), r.get("last_seen_snapshot_id"))
    ]
    assert referencing_2 == []
    assert 11 not in {p["id"] for p in _rows(sb, "mflv_players")}
    kept = next(p for p in _rows(sb, "mflv_players") if p["id"] == 10)
    assert kept["display_name"] == first["displayName"]
    assert kept["first_seen_snapshot_id"] == 1
    assert kept["last_seen_snapshot_id"] == 3
    assert len(_rows(sb, "mflv_snapshot_players")) == N
    _assert_no_dangling(sb)


def test_rename_keeps_player_id_across_snapshots():
    sb = _sb(JOB, JOB_2)
    _, first_id = store_snapshot(sb, _fetched(SAMPLE_ROWS), str(JOB))
    renamed = [{**SAMPLE_ROWS[0], "displayName": "brand new name"}, *SAMPLE_ROWS[1:]]

    outcome, second_id = store_snapshot(sb, _fetched(renamed, DEC_2), str(JOB_2))

    assert outcome == "stored"
    old_id = next(
        p["player_id"]
        for p in _rows(sb, "mflv_snapshot_players")
        if p["snapshot_id"] == first_id and p["display_name"] == SAMPLE_ROWS[0]["displayName"]
    )
    new_id = next(
        p["player_id"]
        for p in _rows(sb, "mflv_snapshot_players")
        if p["snapshot_id"] == second_id and p["display_name"] == "brand new name"
    )
    assert new_id == old_id
    assert len(_rows(sb, "mflv_players")) == N
    player = next(p for p in _rows(sb, "mflv_players") if p["id"] == old_id)
    assert player["display_name"] == "brand new name"
    assert player["first_seen_snapshot_id"] == first_id
    assert player["last_seen_snapshot_id"] == second_id
    aliases = [a for a in _rows(sb, "mflv_player_aliases") if a["player_id"] == old_id]
    assert [(a["display_name"], a["first_seen_snapshot_id"]) for a in aliases] == [
        (SAMPLE_ROWS[0]["displayName"], first_id),
        ("brand new name", second_id),
    ]
    assert len(_rows(sb, "mflv_player_aliases")) == N + 1
    _assert_no_dangling(sb)


def test_ambiguous_rows_are_one_aggregated_error():
    sb = _sb(JOB)
    sb.tables["mflv_snapshots"] = [{"id": 1, "content_hash": "older", "load_status": "complete", "captured_at": OLDER}]
    sb.tables["mflv_players"] = [
        {"id": 2 * k + j, "display_name": f"t{k}", "league_name": None, "films": [f"{film}{k}"],
         "first_seen_snapshot_id": 1, "last_seen_snapshot_id": 1}
        for k in range(22)
        for j, film in enumerate("ab")
    ]
    feed = [{"displayName": f"t{k}", "score": 1, "movies": f"c{k}"} for k in range(22)]

    store_snapshot(sb, _fetched(feed), str(JOB))

    assert len(_rows(sb, "mflv_players")) == 44 + 22
    [error] = sb.get_refresh_job(JOB, table="mflv_jobs")["errors"]
    assert (error["phase"], error["item"]) == ("match", "ambiguous rows")
    assert error["error"].startswith("22 ambiguous matches; created new players for: t0, t1,")
    assert "t19" in error["error"] and "t20" not in error["error"]
    assert error["error"].endswith("(+2 more)")
    _assert_no_dangling(sb)


async def test_http_error_fails_job_without_snapshot():
    sb = _sb(JOB)

    await snapshot_job.run(sb, JOB, http=_live_client(httpx.Response(503)))

    assert sb.get_refresh_job(JOB, table="mflv_jobs")["status"] == "failed"
    assert _rows(sb, "mflv_snapshots") == []
    assert sb.uploads == []


async def test_html_body_fails_job_without_snapshot():
    sb = _sb(JOB)
    html = httpx.Response(200, text="<html><body>Access denied</body></html>")

    await snapshot_job.run(sb, JOB, http=_live_client(html))

    job = sb.get_refresh_job(JOB, table="mflv_jobs")
    assert job["status"] == "failed"
    assert "not valid JSON" in job["errors"][-1]["error"]
    assert _rows(sb, "mflv_snapshots") == []
    assert sb.uploads == []


def test_batches_and_pages_past_batch_size(monkeypatch):
    monkeypatch.setattr(snapshot_job, "BATCH_SIZE", 3)
    sb = _sb(JOB, JOB_2)
    store_snapshot(sb, _fetched(SAMPLE_ROWS), str(JOB))
    rescored = [{**r, "score": 7} for r in SAMPLE_ROWS]

    _, second_id = store_snapshot(sb, _fetched(rescored, DEC_2), str(JOB_2))

    assert len(_rows(sb, "mflv_players")) == N
    assert all(p["last_seen_snapshot_id"] == second_id for p in _rows(sb, "mflv_players"))
    assert len(_rows(sb, "mflv_player_aliases")) == N
    second = [p for p in _rows(sb, "mflv_snapshot_players") if p["snapshot_id"] == second_id]
    assert len(second) == N
    assert {p["score"] for p in second} == {7}
    _assert_no_dangling(sb)


def test_crash_then_other_hash_then_retry():
    sb = _sb(JOB, JOB_2, UUID(int=3))
    h1 = [{**SAMPLE_ROWS[0], "displayName": "only in h1"}, *SAMPLE_ROWS[1:]]
    try:
        store_snapshot(_Crashy(sb), _fetched(h1), str(JOB))
    except _CrashBeforeComplete:
        pass
    [crashed] = _rows(sb, "mflv_snapshots")
    assert crashed["load_status"] == "loading"

    outcome, h2_id = store_snapshot(sb, _fetched(SAMPLE_ROWS), str(JOB_2))

    assert outcome == "stored"
    assert [s["id"] for s in _rows(sb, "mflv_snapshots")] == [h2_id]
    assert len(_rows(sb, "mflv_players")) == N
    _assert_no_dangling(sb)

    outcome, h1_id = store_snapshot(sb, _fetched(h1), str(UUID(int=3)))

    assert outcome == "stored"
    assert [s["load_status"] for s in _rows(sb, "mflv_snapshots")] == ["complete", "complete"]
    assert len(_rows(sb, "mflv_players")) == N
    _assert_no_dangling(sb)


def test_older_capture_loaded_later_keeps_current_name():
    sb = _sb(JOB, JOB_2)
    _, dec_id = store_snapshot(sb, _fetched(SAMPLE_ROWS, DEC_1), str(JOB))
    oct_rows = [{**SAMPLE_ROWS[0], "displayName": "october name"}, *SAMPLE_ROWS[1:]]

    _, oct_id = store_snapshot(
        sb, _fetched(oct_rows, datetime(2026, 10, 20, tzinfo=timezone.utc)), str(JOB_2)
    )

    dec_name = SAMPLE_ROWS[0]["displayName"]
    player = next(p for p in _rows(sb, "mflv_players") if p["display_name"] == dec_name)
    assert player["last_seen_snapshot_id"] == dec_id
    assert player["first_seen_snapshot_id"] == oct_id
    assert {a["display_name"] for a in _rows(sb, "mflv_player_aliases") if a["player_id"] == player["id"]} == {
        dec_name,
        "october name",
    }
    assert all(p["first_seen_snapshot_id"] == oct_id for p in _rows(sb, "mflv_players"))
    assert all(p["last_seen_snapshot_id"] == dec_id for p in _rows(sb, "mflv_players"))
    _assert_no_dangling(sb)


class _CancelAfterFirstPlayersBatch:
    def __init__(self, sb: FakeSupabase, job_id: UUID) -> None:
        self.sb, self.storage, self.job_id = sb, sb.storage, job_id

    def table(self, name: str):
        table = self.sb.table(name)
        if name == "mflv_players":
            insert = table.insert

            def insert_then_cancel(payload):
                self.sb.set_refresh_job_status(self.job_id, "cancelled", table="mflv_jobs")
                return insert(payload)

            table.insert = insert_then_cancel
        return table


async def test_cancel_before_run_writes_nothing():
    sb = _sb(JOB)
    sb.set_refresh_job_status(JOB, "cancelled", table="mflv_jobs")

    await snapshot_job.run(sb, JOB, http=_live_client())

    job = sb.get_refresh_job(JOB, table="mflv_jobs")
    assert job["status"] == "cancelled"
    assert job["finished_at"] is not None
    assert _rows(sb, "mflv_snapshots") == []
    assert _rows(sb, "mflv_players") == []
    assert sb.uploads == []


async def test_cancel_mid_store_stops_writing(monkeypatch):
    monkeypatch.setattr(snapshot_job, "BATCH_SIZE", 2)
    sb = _sb(JOB)

    await snapshot_job.run(
        _CancelAfterFirstPlayersBatch(sb, JOB), JOB, http=_live_client()
    )

    assert len(_rows(sb, "mflv_players")) == 2
    assert _rows(sb, "mflv_player_aliases") == []
    assert _rows(sb, "mflv_snapshot_players") == []
    [snap] = _rows(sb, "mflv_snapshots")
    assert snap["load_status"] == "loading"
    job = sb.get_refresh_job(JOB, table="mflv_jobs")
    assert job["status"] == "cancelled"
    assert job["finished_at"] is not None
    assert "cancelled" in job["log_tail"]


async def test_store_heartbeats_the_job_row_between_batches(monkeypatch):
    monkeypatch.setattr(snapshot_job, "BATCH_SIZE", 2)
    monkeypatch.setattr(job_state, "PROGRESS_FLUSH_EVERY_ITEMS", 1)
    sb = _sb(JOB)

    await snapshot_job.run(sb, JOB, http=_live_client())

    batch_inserts = [
        i for i, w in enumerate(sb.writes)
        if w["table"] == "mflv_snapshot_players" and w["op"] == "insert"
    ]
    assert len(batch_inserts) == -(-N // 2) > 1
    for i in batch_inserts:
        before = sb.writes[i - 1]
        assert before["table"] == "mflv_jobs" and "updated_at" in before["payload"]
    assert sb.get_refresh_job(JOB, table="mflv_jobs")["status"] == "completed"


async def test_stored_snapshot_is_solved():
    sb = _sb(JOB)

    await snapshot_job.run(sb, JOB, http=_live_client())

    [snap] = _rows(sb, "mflv_snapshots")
    points = _rows(sb, "mflv_snapshot_film_points")
    assert {p["vulture_title"] for p in points} == SAMPLE_TITLES
    assert all(p["snapshot_id"] == snap["id"] for p in points)
    assert snap["solved_at"] is not None
    assert snap.get("solve_error") is None


async def test_duplicate_of_unsolved_snapshot_is_solved():
    sb = _sb(JOB, JOB_2)
    await snapshot_job.run(sb, JOB, http=_live_client())
    sb.tables["mflv_snapshot_film_points"] = []
    sb.tables["mflv_snapshots"][0]["solved_at"] = None

    await snapshot_job.run(sb, JOB_2, http=_live_client())

    assert {p["vulture_title"] for p in _rows(sb, "mflv_snapshot_film_points")} == SAMPLE_TITLES
    assert _rows(sb, "mflv_snapshots")[0]["solved_at"] is not None
    assert sb.get_refresh_job(JOB_2, table="mflv_jobs")["progress"]["store"]["solved"] == 1


async def test_solved_snapshot_is_not_solved_again(monkeypatch):
    sb = _sb(JOB, JOB_2)
    await snapshot_job.run(sb, JOB, http=_live_client())

    def fail(_rows):
        raise AssertionError("solved twice")

    monkeypatch.setattr(snapshot_job, "solve_film_points", fail)
    await snapshot_job.run(sb, JOB_2, http=_live_client())

    job = sb.get_refresh_job(JOB_2, table="mflv_jobs")
    assert job["status"] == "completed"
    assert job["progress"]["store"]["solved"] == 0


async def test_rejected_solve_sets_solve_error_and_completes(monkeypatch):
    sb = _sb(JOB)

    def reject(_rows):
        raise SolveRejected("max residual 3.00 exceeds 0.5")

    monkeypatch.setattr(snapshot_job, "solve_film_points", reject)
    await snapshot_job.run(sb, JOB, http=_live_client())

    [snap] = _rows(sb, "mflv_snapshots")
    assert snap["solve_error"] == "max residual 3.00 exceeds 0.5"
    assert snap.get("solved_at") is None
    assert _rows(sb, "mflv_snapshot_film_points") == []
    job = sb.get_refresh_job(JOB, table="mflv_jobs")
    assert job["status"] == "completed"
    assert [e["phase"] for e in job["errors"]] == ["solve"]
    assert len(_rows(sb, "mflv_snapshot_players")) == N
