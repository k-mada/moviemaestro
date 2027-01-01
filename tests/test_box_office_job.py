"""Tests for the Box Office Mojo job (app/mfl/box_office_job.py)."""

from __future__ import annotations

import gzip
import hashlib
from datetime import date, timedelta
from pathlib import Path
from uuid import UUID

import httpx

from app.mfl import box_office_job
from app.mfl.bom_pages import parse_daily
from app.mfl.box_office_job import _weekend_end, _weekend_key, pages_to_fetch
from tests.fakes import FakeSupabase

FIXTURES = Path(__file__).parent / "fixtures"
DAILY = (FIXTURES / "bom_daily_2026-11-29.html").read_bytes()
WEEKEND = (FIXTURES / "bom_weekend_2026W48.html").read_bytes()
DAILY_HASH = hashlib.sha256(repr(parse_daily(DAILY.decode())).encode()).hexdigest()
JOB = UUID("11111111-2222-3333-4444-555555555555")
OCT_2_URL = "https://www.boxofficemojo.com/date/2026-10-02/"
OCT_3_URL = "https://www.boxofficemojo.com/date/2026-10-03/"
OCT_3 = date(2026, 10, 3)
OCT_4 = date(2026, 10, 4)
HUNGER_GAMES = "rl2490269697"


def _sb() -> FakeSupabase:
    sb = FakeSupabase()
    sb.insert_refresh_job(JOB, table="mflv_jobs")
    return sb


def _client(routes: dict[str, httpx.Response]) -> httpx.AsyncClient:
    def handler(request: httpx.Request) -> httpx.Response:
        return routes.get(str(request.url), httpx.Response(404))

    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


async def _no_sleep(_: float) -> None:
    return None


async def _run(sb: FakeSupabase, routes: dict[str, httpx.Response], today: date, sleep=_no_sleep):
    # Each call is a fresh start, as bpdiscord inserts a new running row per run.
    sb.set_refresh_job_status(JOB, "running", table="mflv_jobs")
    await box_office_job.run(sb, JOB, http=_client(routes), today=today, sleep=sleep)


def _job(sb: FakeSupabase) -> dict:
    return sb.get_refresh_job(JOB, table="mflv_jobs")


def _dates(start: date, end: date) -> list[tuple[str, str]]:
    days = (end - start).days + 1
    return [("daily", (start + timedelta(d)).isoformat()) for d in range(days)]


def test_pages_to_fetch_backfills_then_refreshes():
    today = date(2026, 10, 12)
    weekends = [("weekend", "2026W40"), ("weekend", "2026W41")]
    backfill = _dates(date(2026, 10, 2), date(2026, 10, 11)) + weekends

    assert pages_to_fetch(today, set()) == backfill
    assert pages_to_fetch(today, set(backfill)) == _dates(date(2026, 10, 5), date(2026, 10, 11)) + weekends


def test_pages_to_fetch_caps_at_120():
    assert len(pages_to_fetch(date(2027, 6, 1), set())) == 120


async def test_daily_page_stores_raw_page_releases_and_facts():
    sb = _sb()

    await _run(sb, {OCT_2_URL: httpx.Response(200, content=DAILY)}, OCT_3)

    [page] = sb.tables["mflv_bom_pages"]
    assert page["kind"] == "daily"
    assert page["page_key"] == "2026-10-02"
    assert page["url"] == OCT_2_URL
    assert page["content_hash"] == DAILY_HASH
    assert page["raw_path"] == f"bom/daily/2026-10-02/{DAILY_HASH}.html.gz"
    [upload] = sb.uploads
    assert upload["bucket"] == "mflv-raw" and upload["path"] == page["raw_path"]
    assert gzip.decompress(upload["data"]) == DAILY

    releases = {r["release_id"]: r for r in sb.tables["mflv_bom_releases"]}
    assert len(releases) == 3
    assert releases[HUNGER_GAMES] == {
        "release_id": HUNGER_GAMES,
        "title": "The Hunger Games: Sunrise on the Reaping",
        "release_start": "2026-09-23",
    }
    facts = {r["release_id"]: r for r in sb.tables["mflv_box_office"]}
    assert facts[HUNGER_GAMES] == {
        "release_id": HUNGER_GAMES,
        "date": "2026-10-02",
        "gross_to_date": 231195915,
        "is_estimate": False,
        "page_id": page["id"],
    }

    job = _job(sb)
    assert job["status"] == "completed"
    assert job["progress"]["box_office"] == {"pages": 1, "unchanged": 0, "rows": 3}


async def test_weekend_page_stores_no1_for_a_known_release():
    sb = _sb()
    sb.tables["mflv_bom_releases"] = [
        {"release_id": HUNGER_GAMES, "title": "Old title", "release_start": "2026-11-20"}
    ]
    weekend_url = "https://www.boxofficemojo.com/weekend/2026W40/"

    await _run(sb, {weekend_url: httpx.Response(200, content=WEEKEND)}, date(2026, 10, 5))

    [weekend] = sb.tables["mflv_box_office_weekends"]
    assert weekend["weekend_end"] == "2026-10-04"
    assert weekend["release_id"] == HUNGER_GAMES
    assert weekend["weekend_gross"] == 56222186
    [release] = sb.tables["mflv_bom_releases"]
    assert release["title"] == "The Hunger Games: Sunrise on the Reaping"
    assert release["release_start"] == "2026-11-20"


async def test_weekend_with_unknown_release_is_skipped_and_retried():
    sb = _sb()
    weekend_url = "https://www.boxofficemojo.com/weekend/2026W40/"

    await _run(sb, {weekend_url: httpx.Response(200, content=WEEKEND)}, date(2026, 10, 5))

    assert sb.tables.get("mflv_box_office_weekends", []) == []
    assert all(p["kind"] != "weekend" for p in sb.tables.get("mflv_bom_pages", []))
    weekend_errors = [e for e in _job(sb)["errors"] if e["item"] == "weekend 2026W40"]
    assert [e["error"] for e in weekend_errors] == ["No. 1 release not on a daily chart yet"]


async def test_unchanged_page_writes_nothing():
    sb = _sb()
    routes = {OCT_2_URL: httpx.Response(200, content=DAILY)}
    await _run(sb, routes, OCT_3)
    writes_before = len(sb.writes)
    uploads_before = len(sb.uploads)

    await _run(sb, routes, OCT_3)

    assert len(sb.tables["mflv_bom_pages"]) == 1
    assert len(sb.uploads) == uploads_before
    assert not [w for w in sb.writes[writes_before:] if w["table"] != "mflv_jobs"]
    assert _job(sb)["progress"]["box_office"]["unchanged"] == 1


async def test_empty_page_is_skipped_and_retried():
    sb = _sb()
    empty = b"<html><body>No data available.</body></html>"

    await _run(sb, {OCT_2_URL: httpx.Response(200, content=empty)}, OCT_3)

    assert sb.tables.get("mflv_bom_pages", []) == []
    assert sb.uploads == []
    fetched = {(p["kind"], p["page_key"]) for p in sb.tables.get("mflv_bom_pages", [])}
    assert pages_to_fetch(OCT_3, fetched) == [("daily", "2026-10-02")]


async def test_format_error_records_job_error_and_continues():
    sb = _sb()
    broken = DAILY.replace(b">To Date<", b">Cumulative<")

    await _run(
        sb,
        {OCT_2_URL: httpx.Response(200, content=broken), OCT_3_URL: httpx.Response(200, content=DAILY)},
        OCT_4,
    )

    assert [p["page_key"] for p in sb.tables["mflv_bom_pages"]] == ["2026-10-03"]
    job = _job(sb)
    assert job["status"] == "completed"
    [error] = job["errors"]
    assert error["phase"] == "box_office" and error["item"] == "daily 2026-10-02"
    assert "To Date" in error["error"]


async def test_http_error_records_job_error_and_continues():
    sb = _sb()

    await _run(sb, {OCT_3_URL: httpx.Response(200, content=DAILY)}, OCT_4)

    assert [p["page_key"] for p in sb.tables["mflv_bom_pages"]] == ["2026-10-03"]
    [error] = _job(sb)["errors"]
    assert error["item"] == "daily 2026-10-02" and "404" in error["error"]


async def test_cancel_stops_before_next_page():
    sb = _sb()

    async def cancel_on_sleep(_: float) -> None:
        sb.set_refresh_job_status(JOB, "cancelled", table="mflv_jobs")

    await _run(
        sb,
        {OCT_2_URL: httpx.Response(200, content=DAILY), OCT_3_URL: httpx.Response(200, content=DAILY)},
        OCT_4,
        sleep=cancel_on_sleep,
    )

    assert [p["page_key"] for p in sb.tables["mflv_bom_pages"]] == ["2026-10-02"]
    assert _job(sb)["status"] == "cancelled"


def test_weekend_key_follows_bom_numbering():
    assert _weekend_key(date(2026, 11, 29)) == "2026W48"
    assert _weekend_key(date(2026, 10, 4)) == "2026W40"
    assert _weekend_key(date(2027, 1, 3)) == "2027W01"
    assert _weekend_key(date(2022, 1, 2)) == "2021W53"
    for sunday in (date(2026, 11, 29), date(2027, 1, 3), date(2022, 1, 2), date(2027, 1, 10)):
        assert _weekend_end(_weekend_key(sunday)) == sunday


async def test_same_chart_with_new_request_ids_is_unchanged():
    sb = _sb()
    await _run(sb, {OCT_2_URL: httpx.Response(200, content=DAILY)}, OCT_3)
    reloaded = DAILY.replace(b"</body>", b"<script>var ue_id = 'S970DJR3';</script></body>")

    await _run(sb, {OCT_2_URL: httpx.Response(200, content=reloaded)}, OCT_3)

    assert len(sb.tables["mflv_bom_pages"]) == 1
    assert _job(sb)["progress"]["box_office"]["unchanged"] == 1


async def test_failed_fact_write_leaves_no_page_row_and_continues():
    sb = _sb()
    table = sb.table
    failed: list[str] = []

    def failing_table(name):
        t = table(name)
        if name == "mflv_box_office" and not failed:
            failed.append(name)

            def boom(*_, **__):
                raise RuntimeError("upsert timed out")

            t.upsert = boom
        return t

    sb.table = failing_table
    await _run(
        sb,
        {OCT_2_URL: httpx.Response(200, content=DAILY), OCT_3_URL: httpx.Response(200, content=DAILY)},
        OCT_4,
    )

    assert [p["page_key"] for p in sb.tables["mflv_bom_pages"]] == ["2026-10-03"]
    job = _job(sb)
    assert job["status"] == "completed"
    assert [e["item"] for e in job["errors"]] == ["daily 2026-10-02"]
