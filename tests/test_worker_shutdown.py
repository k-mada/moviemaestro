"""A job task cancelled by worker shutdown (redeploy, reload) must leave a terminal row."""

from __future__ import annotations

import asyncio
from datetime import date
from uuid import uuid4

import httpx
import pytest

from app.mfl import box_office_job, snapshot_job
from app.pipeline import orchestrator
from app.pipeline.job_state import WORKER_SHUTDOWN_MESSAGE
from tests.fakes import FakeSupabase


@pytest.mark.asyncio
async def test_app_shutdown_cancels_tracked_jobs():
    # uvicorn re-raises SIGTERM after serve() returns, so asyncio.run never gets to
    # cancel leftover tasks; lifespan shutdown is the last point where job code runs.
    from app import main

    cancelled = asyncio.Event()

    async def job():
        try:
            await _hang()
        except asyncio.CancelledError:
            cancelled.set()
            raise

    async with main.app.router.lifespan_context(main.app):
        main._track(uuid4(), job())
        await asyncio.sleep(0)

    assert cancelled.is_set()
    assert not main._background_tasks


async def _hang(*_args, **_kwargs):
    await asyncio.Event().wait()


def _hanging_client() -> httpx.AsyncClient:
    async def handler(_request: httpx.Request) -> httpx.Response:
        await _hang()
        raise AssertionError("unreachable")

    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


def _start_orchestrator(sb, job_id, monkeypatch):
    monkeypatch.setattr(orchestrator, "_phase_user_scrape", _hang)
    return orchestrator.run(sb, job_id, table="refresh_jobs")


def _start_snapshot(sb, job_id, _monkeypatch):
    return snapshot_job.run(sb, job_id, http=_hanging_client())


def _start_box_office(sb, job_id, _monkeypatch):
    return box_office_job.run(sb, job_id, http=_hanging_client(), today=date(2026, 10, 3))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("table", "start"),
    [
        ("refresh_jobs", _start_orchestrator),
        ("mflv_jobs", _start_snapshot),
        ("mflv_jobs", _start_box_office),
    ],
    ids=["orchestrator", "snapshot", "box_office"],
)
async def test_cancelled_job_is_marked_failed_and_cancel_propagates(table, start, monkeypatch):
    sb = FakeSupabase()
    job_id = uuid4()
    sb.insert_refresh_job(job_id, status="running", table=table)

    task = asyncio.create_task(start(sb, job_id, monkeypatch))
    for _ in range(20):
        await asyncio.sleep(0.01)
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task
    row = sb.get_refresh_job(job_id, table=table)
    assert row["status"] == "failed"
    assert any(e["error"] == WORKER_SHUTDOWN_MESSAGE for e in row["errors"])
