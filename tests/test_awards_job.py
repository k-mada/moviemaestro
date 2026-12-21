"""Tests for the awards job (app/mfl/awards_job.py)."""

from __future__ import annotations

import gzip
import json
from datetime import date
from pathlib import Path
from uuid import UUID

import httpx

from app.mfl import awards_job
from tests.fakes import FakeSupabase

FIXTURES = Path(__file__).parent / "fixtures"
GLOBES = (FIXTURES / "wiki_84th_golden_globe_awards.wikitext").read_text()
GLOBES_PAGE = "84th Golden Globe Awards"
JOB = UUID("11111111-2222-3333-4444-555555555555")
DEC_8 = date(2026, 12, 8)
OCT_20 = date(2026, 10, 20)


def _hub(*events: str) -> str:
    return (
        "<p>Points for nominations and wins. See the calendar below</p>"
        f"<section>{''.join(events)}</section>"
    )


def _cal_event(title: str, on: str, *lines: str) -> str:
    return f"<p><strong>{title}</strong><br/><em>{on}</em></p><p>{'<br/>'.join(lines)}</p>"


GOTHAM = _cal_event(
    "Gotham Awards Nominations",
    "October 27, 2026",
    "Nomination for Best Feature: 15 points",
    "Nomination in any other category: 5 points",
)


def _wiki_table(category: str, *lines: str) -> str:
    head = f"{{{{Award category|#EEE|[[X|{category}]]}}}}"
    return f'{{| class="wikitable"\n|-\n| {head}\n' + "\n".join(lines) + "\n|}\n"


WINNERS_PAGE = _wiki_table(
    "Best Motion Picture – Drama", "* '''''[[Hamnet]]'''''", "** ''[[Sinners]]''"
)


def _parse(revid: int, wikitext: str) -> httpx.Response:
    body = {"parse": {"title": "T", "pageid": 1, "revid": revid, "wikitext": wikitext}}
    return httpx.Response(200, content=json.dumps(body).encode())


class _Web:
    def __init__(self, hub: str | None, wiki: dict[str, httpx.Response] | None = None) -> None:
        self.hub = hub
        self.wiki = wiki or {}
        self.pages: list[str] = []
        self.requests: list[httpx.Request] = []

    def client(self) -> httpx.AsyncClient:
        def handler(request: httpx.Request) -> httpx.Response:
            self.requests.append(request)
            if request.url.host == "en.wikipedia.org":
                page = request.url.params["page"]
                self.pages.append(page)
                return self.wiki.get(page, httpx.Response(404))
            if str(request.url) == awards_job.HUB_URL and self.hub is not None:
                return httpx.Response(200, text=self.hub)
            return httpx.Response(404)

        return httpx.AsyncClient(transport=httpx.MockTransport(handler))


def _sb() -> FakeSupabase:
    sb = FakeSupabase()
    sb.insert_refresh_job(JOB, table="mflv_jobs")
    return sb


async def _no_sleep(_: float) -> None:
    return None


async def _run(sb: FakeSupabase, web: _Web, today: date = DEC_8, sleep=_no_sleep) -> None:
    await awards_job.run(sb, JOB, http=web.client(), today=today, sleep=sleep)


def _job(sb: FakeSupabase) -> dict:
    return sb.get_refresh_job(JOB, table="mflv_jobs")


def _counts(sb: FakeSupabase) -> dict:
    return _job(sb)["progress"]["awards"]


def _stored_event(
    sb: FakeSupabase,
    event_id: int,
    name: str = "Golden Globe Awards",
    kind: str = "nominations",
    on: str = "2026-12-07",
    *,
    wiki_page: str | None = GLOBES_PAGE,
    revid: int | None = None,
) -> None:
    sb.tables.setdefault("mflv_award_events", []).append(
        {
            "id": event_id,
            "season": "2026-27",
            "name": name,
            "kind": kind,
            "announced_on": on,
            "wiki_page": wiki_page,
            "wiki_revid": revid,
            "results_fetched_at": None,
        }
    )


def _results(sb: FakeSupabase, event_id: int) -> list[dict]:
    return [r for r in sb.tables.get("mflv_award_results", []) if r["event_id"] == event_id]


async def test_calendar_inserts_events_and_categories_once():
    sb = _sb()
    await _run(sb, _Web(_hub(GOTHAM)), OCT_20)
    edited = GOTHAM.replace("Best Feature: 15", "Best Feature: 99")

    await _run(sb, _Web(_hub(edited)), OCT_20)

    [event] = sb.tables["mflv_award_events"]
    assert (event["season"], event["name"], event["kind"]) == ("2026-27", "Gotham Awards", "nominations")
    assert event["announced_on"] == "2026-10-27"
    assert event["wiki_page"] == "Gotham Independent Film Awards 2026"
    points = {c["label"]: c["points"] for c in sb.tables["mflv_award_categories"]}
    assert points == {"Best Feature": 15, "*": 5}
    assert _job(sb)["status"] == "completed" and _job(sb)["errors"] == []
    assert all(c["event_id"] == event["id"] for c in sb.tables["mflv_award_categories"])


async def test_calendar_change_counts_drift_and_keeps_stored_row():
    sb = _sb()
    await _run(sb, _Web(_hub(GOTHAM)), OCT_20)
    edited = GOTHAM.replace("Best Feature: 15", "Best Feature: 99").replace(
        "October 27", "October 28"
    )

    await _run(sb, _Web(_hub(edited)), OCT_20)

    assert sb.tables["mflv_award_events"][0]["announced_on"] == "2026-10-27"
    assert _counts(sb)["drift"] == 1
    assert _job(sb)["errors"] == []
    [line] = [x for x in _job(sb)["log_tail"].splitlines() if "drift" in x]
    assert "Gotham Awards (nominations)" in line
    assert "Best Feature" in line and "99" in line and "2026-10-28" in line


async def test_new_category_on_a_stored_event_is_drift_not_inserted():
    sb = _sb()
    await _run(sb, _Web(_hub(GOTHAM)), OCT_20)
    added = GOTHAM.replace(
        "Nomination in any", "Nomination for Best Director: 10 points<br/>Nomination in any"
    )

    await _run(sb, _Web(_hub(added)), OCT_20)

    assert {c["label"] for c in sb.tables["mflv_award_categories"]} == {"Best Feature", "*"}
    assert _counts(sb)["drift"] == 1


async def test_calendar_format_error_still_runs_results():
    sb = _sb()
    _stored_event(sb, 1)

    await _run(sb, _Web("<html></html>", {GLOBES_PAGE: _parse(100, GLOBES)}))

    assert _results(sb, 1)
    errors = _job(sb)["errors"]
    assert [e["item"] for e in errors] == ["calendar"]
    assert _job(sb)["status"] == "completed"


async def test_results_store_rows_raw_page_and_revision():
    sb = _sb()
    _stored_event(sb, 1)

    await _run(sb, _Web(None, {GLOBES_PAGE: _parse(100, GLOBES)}))

    rows = _results(sb, 1)
    drama = [r for r in rows if r["category"] == "Best Motion Picture – Drama"]
    assert drama[0]["film_title"] == "All of a Sudden"
    assert all(r["source"] == "wikipedia" for r in rows)
    event = sb.tables["mflv_award_events"][0]
    assert event["wiki_revid"] == 100 and event["results_fetched_at"] is not None
    [upload] = sb.uploads
    assert (upload["bucket"], upload["path"]) == ("mflv-raw", "wikipedia/1/100.wikitext.gz")
    assert gzip.decompress(upload["data"]).decode() == GLOBES
    assert _counts(sb)["fetched"] == 1 and _counts(sb)["rows"] == len(rows)


async def test_results_refresh_only_recent_or_empty_events():
    sb = _sb()
    _stored_event(sb, 1, "Gotham Awards", on="2026-11-08", wiki_page="Gotham page", revid=5)
    _stored_event(sb, 2, "Spirit Awards", on="2026-11-08", wiki_page="Spirit page")
    sb.tables["mflv_award_results"] = [
        {"id": 1, "event_id": 1, "category": "X", "nominee_text": "Y", "source": "wikipedia"}
    ]
    web = _Web(None, {"Spirit page": _parse(7, GLOBES)})

    await _run(sb, web)

    assert web.pages == ["Spirit page"]


async def test_shared_page_fetched_once():
    sb = _sb()
    _stored_event(sb, 1, kind="nominations", on="2026-12-07")
    _stored_event(sb, 2, kind="winners", on="2026-12-08")
    web = _Web(None, {GLOBES_PAGE: _parse(100, GLOBES + WINNERS_PAGE)})

    await _run(sb, web)

    assert web.pages == [GLOBES_PAGE]
    assert _results(sb, 1) and _results(sb, 2)


async def test_results_skip_future_and_manual_events():
    sb = _sb()
    _stored_event(sb, 1, on="2026-12-09")
    _stored_event(sb, 2, "NYFCC", on="2026-12-01", wiki_page=None)
    web = _Web(None)

    await _run(sb, web)

    assert web.pages == []
    assert _counts(sb)["fetched"] == 0


async def test_unchanged_revision_writes_nothing():
    sb = _sb()
    _stored_event(sb, 1)
    web = _Web(None, {GLOBES_PAGE: _parse(100, GLOBES)})
    await _run(sb, web)
    writes_before = len(sb.writes)

    await _run(sb, web)

    assert not [w for w in sb.writes[writes_before:] if w["table"] != "mflv_jobs"]
    assert len(sb.uploads) == 1
    assert _counts(sb)["unchanged"] == 1


async def test_stub_page_keeps_revision_for_retry():
    sb = _sb()
    _stored_event(sb, 1)

    await _run(sb, _Web(None, {GLOBES_PAGE: _parse(100, "'''The 84th Golden Globes''' will…")}))

    assert sb.tables["mflv_award_events"][0]["wiki_revid"] is None
    assert _results(sb, 1) == []
    assert sb.uploads == []

    web = _Web(None, {GLOBES_PAGE: _parse(101, GLOBES)})
    await _run(sb, web)
    assert web.pages == [GLOBES_PAGE] and _results(sb, 1)


async def test_replace_keeps_manual_rows():
    sb = _sb()
    _stored_event(sb, 1, revid=99)
    sb.tables["mflv_award_results"] = [
        {"id": 1, "event_id": 1, "category": "Best Motion Picture – Drama",
         "nominee_text": "Old Wiki Row", "source": "wikipedia"},
        {"id": 2, "event_id": 1, "category": "Best Motion Picture – Drama",
         "nominee_text": "Hand Entry", "source": "manual"},
    ]

    await _run(sb, _Web(None, {GLOBES_PAGE: _parse(100, GLOBES)}))

    nominees = {r["nominee_text"]: r["source"] for r in _results(sb, 1)}
    assert nominees["Hand Entry"] == "manual"
    assert "Old Wiki Row" not in nominees
    assert len(nominees) > 2


async def test_winners_event_stores_only_wins():
    sb = _sb()
    _stored_event(sb, 1, kind="winners")

    await _run(sb, _Web(None, {GLOBES_PAGE: _parse(100, WINNERS_PAGE)}))

    assert [(r["film_title"], r["is_win"]) for r in _results(sb, 1)] == [("Hamnet", True)]


async def test_winners_event_with_no_wins_yet_is_retried():
    sb = _sb()
    _stored_event(sb, 1, kind="winners")

    await _run(sb, _Web(None, {GLOBES_PAGE: _parse(100, GLOBES)}))

    assert _results(sb, 1) == []
    assert sb.tables["mflv_award_events"][0]["wiki_revid"] is None


async def test_wiki_error_records_error_and_continues():
    sb = _sb()
    _stored_event(sb, 1, "Gotham Awards", on="2026-12-01", wiki_page="Missing page")
    _stored_event(sb, 2)
    missing = httpx.Response(200, json={"error": {"code": "missingtitle", "info": "no page"}})

    await _run(sb, _Web(None, {"Missing page": missing, GLOBES_PAGE: _parse(100, GLOBES)}))

    [error] = [e for e in _job(sb)["errors"] if e["item"] != "calendar"]
    assert error["item"] == "Gotham Awards (nominations)" and "missingtitle" in error["error"]
    assert _counts(sb)["fetched"] == 1
    assert _results(sb, 2)
    assert _job(sb)["status"] == "completed"


async def test_cancel_stops_before_next_fetch():
    sb = _sb()
    _stored_event(sb, 1, "Gotham Awards", on="2026-12-01", wiki_page="Gotham page")
    _stored_event(sb, 2)
    web = _Web(None, {"Gotham page": _parse(5, GLOBES), GLOBES_PAGE: _parse(100, GLOBES)})

    async def cancel_on_sleep(_: float) -> None:
        sb.set_refresh_job_status(JOB, "cancelled", table="mflv_jobs")

    await _run(sb, web, sleep=cancel_on_sleep)

    assert len(web.pages) == 1
    assert _job(sb)["status"] == "cancelled"


async def test_wikipedia_request_shape():
    sb = _sb()
    _stored_event(sb, 1)
    web = _Web(None, {GLOBES_PAGE: _parse(100, GLOBES)})

    await _run(sb, web)

    [wiki] = [r for r in web.requests if r.url.host == "en.wikipedia.org"]
    assert wiki.headers["User-Agent"] == "moviemaestro/1.0 (+https://www.thebigpicdiscord.com)"
    assert dict(wiki.url.params) == {
        "action": "parse",
        "page": GLOBES_PAGE,
        "prop": "wikitext|revid",
        "format": "json",
        "formatversion": "2",
        "maxlag": "5",
        "redirects": "1",
    }


async def test_failed_category_insert_leaves_no_event():
    sb = _sb()
    table = sb.table

    def failing_table(name):
        t = table(name)
        if name == "mflv_award_categories":

            def boom(*_, **__):
                raise RuntimeError("check constraint")

            t.insert = boom
        return t

    sb.table = failing_table
    await _run(sb, _Web(_hub(GOTHAM)), OCT_20)

    assert sb.tables.get("mflv_award_events", []) == []
    assert [e["item"] for e in _job(sb)["errors"]] == ["calendar"]


async def test_failed_write_keeps_the_previous_rows():
    sb = _sb()
    _stored_event(sb, 1)
    await _run(sb, _Web(None, {GLOBES_PAGE: _parse(100, GLOBES)}))
    before = sorted(r["nominee_text"] for r in _results(sb, 1))
    table = sb.table

    def failing_table(name):
        t = table(name)
        if name == "mflv_award_results":

            def boom(*_, **__):
                raise RuntimeError("timeout")

            t.upsert = boom
            t.insert = boom
        return t

    sb.table = failing_table
    await _run(sb, _Web(None, {GLOBES_PAGE: _parse(101, WINNERS_PAGE)}))

    assert sorted(r["nominee_text"] for r in _results(sb, 1)) == before
    assert sb.tables["mflv_award_events"][0]["wiki_revid"] == 100


async def test_rows_that_left_the_page_are_removed_and_kept_rows_updated():
    sb = _sb()
    _stored_event(sb, 1)
    drama = "Best Motion Picture – Drama"
    nominees = _wiki_table(drama, "* ''[[Hamnet]]''", "* ''[[Sinners]]''")
    await _run(sb, _Web(None, {GLOBES_PAGE: _parse(100, nominees)}))

    await _run(sb, _Web(None, {GLOBES_PAGE: _parse(101, WINNERS_PAGE)}))

    assert {r["nominee_text"]: r["is_win"] for r in _results(sb, 1)} == {
        "Hamnet": True,
        "Sinners": False,
    }

    one_left = _wiki_table(drama, "* " + "'" * 5 + "[[Hamnet]]" + "'" * 5)
    await _run(sb, _Web(None, {GLOBES_PAGE: _parse(102, one_left)}))
    assert {r["nominee_text"] for r in _results(sb, 1)} == {"Hamnet"}


async def test_no_rows_days_after_the_announcement_is_an_error():
    sb = _sb()
    _stored_event(sb, 1, on="2026-12-01")

    await _run(sb, _Web(None, {GLOBES_PAGE: _parse(100, "#REDIRECT [[Elsewhere]]")}))

    [error] = [e for e in _job(sb)["errors"] if e["item"] != "calendar"]
    assert error["item"] == "Golden Globe Awards (nominations)"
    assert "no results" in error["error"]
