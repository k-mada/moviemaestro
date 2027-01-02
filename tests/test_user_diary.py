"""Tests for app/pipeline/user_diary.py and app/pipeline/diary_backfill.py.

letterboxdpy's diary extractor is replaced by a page-keyed fake, so these
cover the sync contract: pagination, row shape, the delete guard, failure
classification and the release-year fill.
"""

from __future__ import annotations

import subprocess
from datetime import date

import pytest
from letterboxdpy.core.exceptions import AccessDeniedError, PrivateRouteError

from app.pipeline import diary_backfill, letterboxd_throttle, user_diary
from tests.fakes import FakeSupabase


def _entry(slug: str, day: str, *, rating=None, rewatch=False, review=False, release=2001):
    return {
        "slug": slug,
        "release": release,
        "date": f"{day}T00:00:00",
        "actions": {"rating": rating, "rewatched": rewatch, "reviewed": review, "liked": False},
    }


def _page(start_id: int, count: int, day: str = "2026-03-01") -> dict:
    return {str(start_id + i): _entry(f"film-{start_id + i}", day) for i in range(count)}


@pytest.fixture
def sb() -> FakeSupabase:
    fake = FakeSupabase()
    fake.tables["user_diary_entries"] = []
    fake.tables["user_diary_syncs"] = []
    fake.insert_users("member")
    return fake


@pytest.fixture
def diary(monkeypatch):
    """pages[(user, page)] -> entries dict, or an exception to raise."""
    pages: dict[tuple[str, int], object] = {}
    calls: list[tuple[str, int, int]] = []

    def fake_page(lbusername: str, year: int, page: int) -> dict:
        calls.append((lbusername, year, page))
        result = pages.get((lbusername, page), {})
        if isinstance(result, Exception):
            raise result
        return {"entries": result}

    monkeypatch.setattr(user_diary, "_diary_page", fake_page)

    async def _no_sleep(_seconds):
        return None

    monkeypatch.setattr(letterboxd_throttle, "_sleep", _no_sleep)
    monkeypatch.setattr(letterboxd_throttle, "_RETRY_BACKOFF_SECONDS", (0.0,))
    return pages, calls


def _stored(sb: FakeSupabase) -> dict[int, dict]:
    return {r["viewing_id"]: r for r in sb.tables["user_diary_entries"]}


def _sync(sb: FakeSupabase) -> dict:
    (row,) = sb.tables["user_diary_syncs"]
    return row


class TestScrape:
    async def test_maps_entries_to_viewing_rows(self, sb, diary):
        pages, _ = diary
        pages[("member", 1)] = {
            "11": _entry("a", "2026-01-02", rating=4.5, rewatch=True, review=True),
            "12": _entry("b", "2026-02-03"),
        }

        result = await user_diary.sync_member_year(sb, "member", 2026)

        assert result.status == "complete"
        assert _stored(sb)[11] | {"updated_at": None} == {
            "viewing_id": 11,
            "lbusername": "member",
            "film_slug": "a",
            "watched_on": "2026-01-02",
            "rating": 4.5,
            "rewatch": True,
            "has_review": True,
            "updated_at": None,
        }
        assert _stored(sb)[12]["rating"] is None
        assert _sync(sb) | {"scraped_at": None} == {
            "lbusername": "member", "year": 2026, "status": "complete",
            "entry_count": 2, "pages": 1, "scraped_at": None, "error": None,
        }

    async def test_follows_full_pages_and_stops_on_a_short_one(self, sb, diary):
        pages, calls = diary
        pages[("member", 1)] = _page(100, 50)
        pages[("member", 2)] = _page(200, 3)

        result = await user_diary.sync_member_year(sb, "member", 2026)

        assert [c[2] for c in calls] == [1, 2]
        assert result.entry_count == 53
        assert result.pages == 2

    async def test_skips_rows_without_a_slug_or_outside_the_year(self, sb, diary):
        pages, _ = diary
        pages[("member", 1)] = {
            "1": _entry("kept", "2026-05-05"),
            "2": _entry("", "2026-05-05"),
            "3": _entry("last-year", "2025-12-31"),
            "x": _entry("bad-id", "2026-05-05"),
        }

        result = await user_diary.sync_member_year(sb, "member", 2026)

        assert list(_stored(sb)) == [1]
        assert result.skipped == 3


class TestDeleteGuard:
    async def test_complete_scrape_removes_entries_deleted_on_letterboxd(self, sb, diary):
        pages, _ = diary
        sb.tables["user_diary_entries"] += [
            {"viewing_id": 1, "lbusername": "member", "film_slug": "a", "watched_on": "2026-01-01"},
            {"viewing_id": 2, "lbusername": "member", "film_slug": "gone", "watched_on": "2026-01-02"},
            {"viewing_id": 3, "lbusername": "member", "film_slug": "old", "watched_on": "2025-06-01"},
        ]
        pages[("member", 1)] = {"1": _entry("a", "2026-01-01")}

        result = await user_diary.sync_member_year(sb, "member", 2026)

        assert sorted(_stored(sb)) == [1, 3]
        assert result.deleted == 1

    async def test_reads_stored_entries_past_one_response_page(self, sb, diary, monkeypatch):
        pages, _ = diary
        monkeypatch.setattr(user_diary, "READ_PAGE", 2)
        sb.tables["user_diary_entries"] += [
            {"viewing_id": i, "lbusername": "member", "film_slug": f"f{i}", "watched_on": "2026-01-01"}
            for i in range(1, 6)
        ]
        pages[("member", 1)] = {"1": _entry("f1", "2026-01-01")}

        result = await user_diary.sync_member_year(sb, "member", 2026)

        assert list(_stored(sb)) == [1]
        assert result.deleted == 4

    async def test_keeps_stored_entries_whose_row_failed_to_parse(self, sb, diary):
        pages, _ = diary
        sb.tables["user_diary_entries"] += [
            {"viewing_id": 1, "lbusername": "member", "film_slug": "a", "watched_on": "2026-01-01"},
            {"viewing_id": 2, "lbusername": "member", "film_slug": "b", "watched_on": "2026-01-02"},
        ]
        broken = _entry("b", "2026-01-02")
        broken["date"] = None
        pages[("member", 1)] = {"1": _entry("a", "2026-01-01"), "2": broken}

        result = await user_diary.sync_member_year(sb, "member", 2026)

        assert sorted(_stored(sb)) == [1, 2]
        assert result.deleted == 0

    async def test_empty_scrape_over_stored_entries_is_suspect_and_deletes_nothing(self, sb, diary):
        sb.tables["user_diary_entries"].append(
            {"viewing_id": 1, "lbusername": "member", "film_slug": "a", "watched_on": "2026-01-01"}
        )

        result = await user_diary.sync_member_year(sb, "member", 2026)

        assert result.status == "suspect_empty"
        assert list(_stored(sb)) == [1]
        assert _sync(sb)["status"] == "suspect_empty"

    async def test_empty_scrape_with_nothing_stored_is_complete(self, sb, diary):
        result = await user_diary.sync_member_year(sb, "member", 2026)
        assert result.status == "complete"
        assert _sync(sb)["entry_count"] == 0


class TestFailures:
    async def test_private_profile_is_recorded_as_failed(self, sb, diary):
        pages, _ = diary
        pages[("member", 1)] = PrivateRouteError("private")

        result = await user_diary.sync_member_year(sb, "member", 2026)

        assert result.status == "failed"
        assert _sync(sb)["error"] == "private profile"

    async def test_failed_scrape_keeps_stored_entries(self, sb, diary):
        pages, _ = diary
        sb.tables["user_diary_entries"].append(
            {"viewing_id": 1, "lbusername": "member", "film_slug": "a", "watched_on": "2026-01-01"}
        )
        pages[("member", 2)] = ValueError("table changed")
        pages[("member", 1)] = _page(100, 50)

        result = await user_diary.sync_member_year(sb, "member", 2026)

        assert result.status == "failed"
        assert list(_stored(sb)) == [1]

    async def test_block_propagates_without_a_sync_row(self, sb, diary):
        pages, _ = diary
        pages[("member", 1)] = AccessDeniedError("blocked")

        with pytest.raises(AccessDeniedError):
            await user_diary.sync_member_year(sb, "member", 2026)
        assert sb.tables["user_diary_syncs"] == []

    async def test_dry_run_writes_nothing(self, sb, diary):
        pages, _ = diary
        pages[("member", 1)] = _page(100, 2)

        result = await user_diary.sync_member_year(sb, "member", 2026, dry_run=True)

        assert result.entry_count == 2
        assert sb.tables["user_diary_entries"] == []
        assert sb.tables["user_diary_syncs"] == []


class TestDefaultDiaryYears:
    @pytest.mark.parametrize(
        ("today", "years"),
        [
            (date(2027, 6, 1), [2027]),
            (date(2027, 1, 1), [2026, 2027]),
            (date(2027, 1, 31), [2026, 2027]),
            (date(2027, 2, 1), [2027]),
            (date(2027, 12, 31), [2027]),
        ],
    )
    def test_current_year_plus_previous_in_january(self, today, years):
        assert user_diary.default_diary_years(today) == years


class TestFillReleaseYears:
    def test_fills_only_null_and_plausible_years(self, sb):
        sb.tables["Films"] = [
            {"film_slug": "no-year", "release_year": None},
            {"film_slug": "has-year", "release_year": 2000},
            {"film_slug": "too-old", "release_year": None},
        ]

        filled = user_diary.fill_release_years(
            sb, {"no-year": 2024, "has-year": 2024, "too-old": 1700, "not-in-films": 2024}
        )

        years = {r["film_slug"]: r["release_year"] for r in sb.tables["Films"]}
        assert years == {"no-year": 2024, "has-year": 2000, "too-old": None}
        assert filled == 1


class TestBackfill:
    async def test_runs_discord_members_only_and_stops_on_a_block(self, sb, diary):
        pages, calls = diary
        sb.insert_users("outsider", is_discord=False)
        sb.insert_users("zed")
        pages[("member", 1)] = _page(100, 1)
        pages[("zed", 1)] = AccessDeniedError("blocked")

        report = await diary_backfill.run(sb, 2026)

        assert {c[0] for c in calls} == {"member", "zed"}
        assert report.members == {"member": "complete"}
        assert report.blocked is True

    async def test_a_db_error_on_one_member_is_recorded_and_the_run_continues(self, sb, diary, monkeypatch):
        pages, calls = diary
        sb.insert_users("zed")
        pages[("member", 1)] = _page(100, 1)
        pages[("zed", 1)] = _page(200, 1)
        real_sync = diary_backfill.sync_member_year

        async def flaky_sync(supabase, lbusername, year, *, dry_run=False):
            if lbusername == "member":
                raise RuntimeError("PostgREST timeout")
            return await real_sync(supabase, lbusername, year, dry_run=dry_run)

        monkeypatch.setattr(diary_backfill, "sync_member_year", flaky_sync)

        report = await diary_backfill.run(sb, 2026)

        assert report.members == {"member": "failed", "zed": "complete"}
        assert report.blocked is False

    async def test_scrapes_missing_films_and_fills_null_release_years(self, sb, diary, monkeypatch):
        pages, _ = diary
        pages[("member", 1)] = {
            "1": _entry("no-year", "2026-01-01", release=1999),
            "2": _entry("has-year", "2026-01-02", release=1999),
            "3": _entry("new-film", "2026-01-03", release=2026),
        }
        sb.tables["Films"] += [
            {"film_slug": "no-year", "release_year": None},
            {"film_slug": "has-year", "release_year": 2000},
        ]
        sb.rpcs["get_missing_films"] = lambda: ["new-film"]
        scraped: list[str] = []

        def fake_scrape(supabase, slug):
            scraped.append(slug)
            supabase.tables["Films"].append({"film_slug": slug, "release_year": None})

        monkeypatch.setattr(diary_backfill, "scrape_and_upsert_film", fake_scrape)

        report = await diary_backfill.run(sb, 2026)

        years = {r["film_slug"]: r["release_year"] for r in sb.tables["Films"]}
        assert scraped == ["new-film"]
        assert years == {"no-year": 1999, "has-year": 2000, "new-film": 2026}
        assert report.years_filled == 2


class TestEnrichAfterBackfill:
    @pytest.fixture
    def ran(self, monkeypatch, tmp_path):
        """Stub the scrape; record each `yarn enrich:films` call and answer with `returncode`."""
        async def fake_run(supabase, year, *, users=None, dry_run=False):
            return diary_backfill.BackfillReport(members={"member": "complete"})

        calls: list[tuple[list[str], object]] = []
        state = {"returncode": 0}

        def fake_subprocess_run(cmd, cwd, check):
            calls.append((cmd, cwd))
            return subprocess.CompletedProcess(cmd, state["returncode"])

        (tmp_path / "package.json").write_text("{}")
        monkeypatch.setenv("BPDISCORD_DIR", str(tmp_path))
        monkeypatch.setattr(diary_backfill, "run", fake_run)
        monkeypatch.setattr("app.db.get_supabase", lambda: None)
        monkeypatch.setattr(diary_backfill.subprocess, "run", fake_subprocess_run)
        return calls, state, tmp_path

    def test_runs_enrich_for_the_same_year_without_prompting(self, ran):
        calls, _, checkout = ran
        assert diary_backfill.main(["--year", "2026"]) == 0
        assert calls == [(["yarn", "enrich:films", "--year", "2026", "--yes"], checkout)]

    def test_a_failed_enrich_fails_the_run(self, ran):
        calls, state, _ = ran
        state["returncode"] = 1
        assert diary_backfill.main(["--year", "2026"]) == 1
        assert len(calls) == 1

    @pytest.mark.parametrize("flag", ["--dry-run", "--no-enrich"])
    def test_skips_enrich(self, ran, flag):
        calls, _, _ = ran
        assert diary_backfill.main(["--year", "2026", flag]) == 0
        assert calls == []

    def test_fails_loudly_without_a_bpdiscord_checkout(self, ran, monkeypatch, tmp_path):
        calls, _, _ = ran
        monkeypatch.setenv("BPDISCORD_DIR", str(tmp_path / "missing"))
        assert diary_backfill.main(["--year", "2026"]) == 1
        assert calls == []
