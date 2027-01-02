import threading
import time
from uuid import uuid4

import pytest

from app.pipeline import job_state
from app.pipeline.job_state import JobState
from tests.fakes import FakeSupabase

JOB_ID = uuid4()


@pytest.fixture
def sb() -> FakeSupabase:
    s = FakeSupabase()
    s.insert_refresh_job(JOB_ID, status="running")
    return s


def _update_payloads(sb: FakeSupabase) -> list[dict]:
    return [w["payload"] for w in sb.writes if w["op"] == "update" and w["table"] == "refresh_jobs"]


class TestCancelDetection:
    def test_returns_false_for_running(self, sb):
        s = JobState(sb, JOB_ID, table='refresh_jobs')
        assert s.should_stop() is False

    def test_returns_true_for_cancelled(self, sb):
        sb.set_refresh_job_status(JOB_ID, "cancelled")
        s = JobState(sb, JOB_ID, table='refresh_jobs')
        assert s.should_stop() is True

    @pytest.mark.parametrize("status", ["failed", "completed"])
    def test_returns_true_when_row_no_longer_running(self, sb, status):
        # bpdiscord fails a running row that stops reporting; a late worker must stop.
        sb.set_refresh_job_status(JOB_ID, status)
        s = JobState(sb, JOB_ID, table='refresh_jobs')
        assert s.should_stop() is True

    def test_returns_true_when_row_missing(self, sb):
        s = JobState(sb, uuid4(), table='refresh_jobs')  # unknown id
        # Defensive: a missing row means someone deleted it — treat as cancel.
        assert s.should_stop() is True


class TestAnotherJobRunning:
    def test_false_when_only_self_running(self, sb):
        s = JobState(sb, JOB_ID, table='refresh_jobs')
        assert s.another_job_running() is False

    def test_true_when_another_job_running(self, sb):
        other = uuid4()
        sb.insert_refresh_job(other, status="running")
        s = JobState(sb, JOB_ID, table='refresh_jobs')
        assert s.another_job_running() is True

    def test_false_when_other_jobs_are_completed(self, sb):
        sb.insert_refresh_job(uuid4(), status="completed")
        sb.insert_refresh_job(uuid4(), status="cancelled")
        s = JobState(sb, JOB_ID, table='refresh_jobs')
        assert s.another_job_running() is False


class TestProgressThrottling:
    def test_set_phase_writes_immediately(self, sb):
        s = JobState(sb, JOB_ID, table='refresh_jobs')
        s.set_phase("user_scrape", total=10)
        payloads = _update_payloads(sb)
        assert any("phase" in p and p["phase"] == "user_scrape" for p in payloads)

    def test_update_below_threshold_does_not_flush(self, sb):
        s = JobState(sb, JOB_ID, table='refresh_jobs')
        s.set_phase("user_scrape", total=10)
        sb.writes.clear()
        s.update_progress("user_scrape", processed=1)
        s.update_progress("user_scrape", processed=2)
        s.update_progress("user_scrape", processed=3)
        s.update_progress("user_scrape", processed=4)
        # 4 items < 5 threshold; no time has passed; no flush.
        assert sb.writes == []

    def test_update_flushes_after_5_items(self, sb):
        s = JobState(sb, JOB_ID, table='refresh_jobs')
        s.set_phase("user_scrape", total=10)
        sb.writes.clear()
        for i in range(5):
            s.update_progress("user_scrape", processed=i + 1)
        # The 5th call triggers a flush.
        assert len(sb.writes) == 1

    def test_update_flushes_after_3_seconds(self, sb, monkeypatch):
        s = JobState(sb, JOB_ID, table='refresh_jobs')
        s.set_phase("user_scrape", total=10)
        sb.writes.clear()
        # Capture real monotonic before patching to avoid recursion in our shim.
        real_monotonic = job_state.time.monotonic
        s.update_progress("user_scrape", processed=1)
        baseline = real_monotonic()
        monkeypatch.setattr(job_state.time, "monotonic", lambda: baseline + 4.0)
        s.update_progress("user_scrape", processed=2)
        assert len(sb.writes) >= 1

    def test_update_with_flush_writes_immediately(self, sb):
        s = JobState(sb, JOB_ID, table='refresh_jobs')
        s.set_phase("user_scrape", total=10)
        sb.writes.clear()
        s.update_progress("user_scrape", current="alice", flush=True)
        assert _update_payloads(sb)[-1]["progress"]["user_scrape"]["current"] == "alice"

    def test_flush_progress_forces_write(self, sb):
        s = JobState(sb, JOB_ID, table='refresh_jobs')
        s.set_phase("user_scrape", total=10)
        sb.writes.clear()
        s.update_progress("user_scrape", processed=1)
        s.flush_progress()
        assert any(w["op"] == "update" for w in sb.writes)


class TestLogTail:
    def test_keeps_only_last_50_lines(self, sb):
        s = JobState(sb, JOB_ID, table='refresh_jobs')
        for i in range(60):
            s.append_log(f"line {i}")
        s.flush_progress()
        row = sb.get_refresh_job(JOB_ID)
        lines = row["log_tail"].split("\n")
        assert len(lines) == 50
        # Last 50 of 60 preserved → lines 10..59. Earliest 10 dropped.
        assert "line 59" in lines[-1]
        assert "line 10" in lines[0]
        assert not any("line 9 " in l or l.endswith("line 9") for l in lines)


class TestErrors:
    def test_add_error_appends_to_errors_array(self, sb):
        s = JobState(sb, JOB_ID, table='refresh_jobs')
        s.add_error("user_scrape", "alice", ValueError("nope"))
        row = sb.get_refresh_job(JOB_ID)
        assert len(row["errors"]) == 1
        assert row["errors"][0]["item"] == "alice"
        assert "ValueError" in row["errors"][0]["error"]
        assert row["errors"][0]["phase"] == "user_scrape"

    def test_add_error_writes_log_line_too(self, sb):
        s = JobState(sb, JOB_ID, table='refresh_jobs')
        s.add_error("film_ratings", "parasite", "boom")
        row = sb.get_refresh_job(JOB_ID)
        assert "ERROR film_ratings/parasite" in row["log_tail"]


class TestRowNoLongerRunning:
    STALE = {"phase": "trigger", "item": None, "error": "stale: worker stopped reporting"}

    @pytest.fixture
    def failed_row(self, sb):
        row = sb.get_refresh_job(JOB_ID)
        row.update(status="failed", finished_at="then", errors=[self.STALE], progress={"p": 1})
        return row

    def test_progress_and_error_writes_do_not_land(self, sb, failed_row):
        s = JobState(sb, JOB_ID, table='refresh_jobs')
        s.set_phase("film_ratings", processed=0)
        s.update_progress("film_ratings", processed=3)
        s.flush_progress()
        s.add_error("film_ratings", "parasite", "boom")
        assert failed_row["errors"] == [self.STALE]
        assert failed_row["progress"] == {"p": 1}
        assert failed_row["phase"] is None

    def test_mark_cancelled_leaves_a_failed_row_alone(self, sb, failed_row):
        s = JobState(sb, JOB_ID, table='refresh_jobs')
        s.mark_cancelled()
        assert failed_row["errors"] == [self.STALE]
        assert failed_row["finished_at"] == "then"


class TestThreadSafety:
    def test_mutation_waits_for_an_in_flight_write(self, sb, monkeypatch):
        # A cancelled to_thread step keeps running while the shutdown write runs.
        s = JobState(sb, JOB_ID, table='refresh_jobs')
        inside, release = threading.Event(), threading.Event()
        real_table = sb.table

        def slow_table(name):
            inside.set()
            release.wait(timeout=5)
            return real_table(name)

        monkeypatch.setattr(sb, "table", slow_table)
        writer = threading.Thread(target=s.flush_progress)
        writer.start()
        assert inside.wait(timeout=5)
        logger = threading.Thread(target=s.append_log, args=("late line",))
        logger.start()
        logger.join(timeout=0.1)
        lines_during_write = len(s._log)
        release.set()
        writer.join(timeout=5)
        logger.join(timeout=5)
        assert lines_during_write == 0
        assert len(s._log) == 1


class TestShutdown:
    @pytest.mark.asyncio
    async def test_fail_on_shutdown_marks_failed(self, sb):
        s = JobState(sb, JOB_ID, table='refresh_jobs')
        await s.fail_on_shutdown()
        row = sb.get_refresh_job(JOB_ID)
        assert row["status"] == "failed"
        assert any(e["error"] == job_state.WORKER_SHUTDOWN_MESSAGE for e in row["errors"])

    @pytest.mark.asyncio
    async def test_fail_on_shutdown_swallows_write_errors(self, sb, monkeypatch):
        s = JobState(sb, JOB_ID, table='refresh_jobs')

        def boom(*_a, **_k):
            raise ConnectionError("supabase unreachable")

        monkeypatch.setattr(s, "_write", boom)
        await s.fail_on_shutdown()


class TestTerminalStates:
    def test_complete_sets_status_and_finished_at(self, sb):
        s = JobState(sb, JOB_ID, table='refresh_jobs')
        s.complete()
        row = sb.get_refresh_job(JOB_ID)
        assert row["status"] == "completed"
        assert row["finished_at"] is not None
        assert row["phase"] is None

    def test_fail_sets_status_failed_and_records_message(self, sb):
        s = JobState(sb, JOB_ID, table='refresh_jobs')
        s.fail("DB unreachable")
        row = sb.get_refresh_job(JOB_ID)
        assert row["status"] == "failed"
        # The message is appended to errors[] as a synthetic orchestrator-phase entry.
        assert any("DB unreachable" in e["error"] for e in row["errors"])

    def test_mark_cancelled_does_not_change_status(self, sb):
        # Cancellation flips status externally; we just stamp finished_at.
        sb.set_refresh_job_status(JOB_ID, "cancelled")
        s = JobState(sb, JOB_ID, table='refresh_jobs')
        s.mark_cancelled()
        row = sb.get_refresh_job(JOB_ID)
        assert row["status"] == "cancelled"
        assert row["finished_at"] is not None

    def test_complete_is_noop_when_row_already_cancelled(self, sb):
        # Race: admin cancels between last should_stop() poll and complete().
        # The terminal write must not overwrite the cancelled status.
        sb.set_refresh_job_status(JOB_ID, "cancelled")
        s = JobState(sb, JOB_ID, table='refresh_jobs')
        s.complete()
        row = sb.get_refresh_job(JOB_ID)
        assert row["status"] == "cancelled"
        # The guarded update should match zero rows.
        update_writes = [w for w in sb.writes if w["op"] == "update"]
        assert update_writes and update_writes[-1]["matched"] == 0

    def test_fail_is_noop_when_row_already_cancelled(self, sb):
        # Same race as above, but for the failure path.
        sb.set_refresh_job_status(JOB_ID, "cancelled")
        s = JobState(sb, JOB_ID, table='refresh_jobs')
        s.fail("boom")
        row = sb.get_refresh_job(JOB_ID)
        assert row["status"] == "cancelled"
        update_writes = [w for w in sb.writes if w["op"] == "update"]
        assert update_writes and update_writes[-1]["matched"] == 0

    def test_fail_blocked_sets_failed_with_reason(self, sb):
        s = JobState(sb, JOB_ID, table="refresh_jobs")
        s.fail_blocked("user_scrape", RuntimeError("IP blocked"))
        row = sb.get_refresh_job(JOB_ID)
        assert row["status"] == "failed"
        assert row["finished_at"] is not None
        blocked = [e for e in row["errors"] if e.get("reason") == "letterboxd_blocked"]
        assert len(blocked) == 1
        assert blocked[0]["phase"] == "user_scrape"
        assert blocked[0]["item"] is None
        assert "RuntimeError: IP blocked" in blocked[0]["error"]

    def test_fail_blocked_preserves_prior_errors(self, sb):
        s = JobState(sb, JOB_ID, table="refresh_jobs")
        s.add_error("user_scrape", "alice", ValueError("alice broke"))
        s.fail_blocked("user_scrape", RuntimeError("IP blocked"))
        row = sb.get_refresh_job(JOB_ID)
        assert any(e["item"] == "alice" for e in row["errors"])
        assert any(e.get("reason") == "letterboxd_blocked" for e in row["errors"])

    def test_fail_blocked_is_noop_when_row_already_cancelled(self, sb):
        # Same cancel race as fail(): the only_if_running guard must let the
        # external cancellation win.
        sb.set_refresh_job_status(JOB_ID, "cancelled")
        s = JobState(sb, JOB_ID, table="refresh_jobs")
        s.fail_blocked("user_scrape", RuntimeError("IP blocked"))
        row = sb.get_refresh_job(JOB_ID)
        assert row["status"] == "cancelled"
        update_writes = [w for w in sb.writes if w["op"] == "update"]
        assert update_writes and update_writes[-1]["matched"] == 0
