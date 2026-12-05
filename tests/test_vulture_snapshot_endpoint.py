"""HTTP tests for POST /mfl/vulture-snapshot."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from app.main import app
from app.settings import get_settings
from tests.conftest import TEST_SECRET, _override_settings

JOB_ID = "11111111-2222-3333-4444-555555555555"
AUTH = {"Authorization": f"Bearer {TEST_SECRET}"}


@pytest.fixture
def runs(monkeypatch) -> list[dict]:
    calls: list[dict] = []

    async def fake_run(supabase, job_id, *, http=None):
        calls.append({"supabase": supabase, "job_id": job_id})

    monkeypatch.setattr("app.main.snapshot_job.run", fake_run)
    monkeypatch.setattr("app.main.get_supabase", lambda: "FAKE_SUPABASE")
    return calls


@pytest.fixture
def client(runs):
    app.dependency_overrides[get_settings] = _override_settings
    try:
        yield TestClient(app)
    finally:
        app.dependency_overrides.clear()


def test_requires_bearer(client, runs):
    r = client.post("/mfl/vulture-snapshot", json={"job_id": JOB_ID})
    assert r.status_code == 401
    r = client.post(
        "/mfl/vulture-snapshot",
        headers={"Authorization": "Bearer wrong"},
        json={"job_id": JOB_ID},
    )
    assert r.status_code == 401
    assert runs == []


@pytest.mark.parametrize("body", [{}, {"source": "live"}])
def test_accepts_and_spawns(client, runs, body):
    r = client.post("/mfl/vulture-snapshot", headers=AUTH, json={"job_id": JOB_ID, **body})
    assert r.status_code == 202
    assert r.json() == {"job_id": JOB_ID, "status": "accepted"}
    assert len(runs) == 1
    assert str(runs[0]["job_id"]) == JOB_ID
    assert "source" not in runs[0]
    assert runs[0]["supabase"] == "FAKE_SUPABASE"
