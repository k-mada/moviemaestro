"""Tests for app/pipeline/tmdb_enrich.py: the wire contract with bpdiscord's
POST /api/internal/enrich-films. The phase loop is tested in test_orchestrator.py."""

from __future__ import annotations

import json

import httpx
import pytest

from app.pipeline.tmdb_enrich import (
    EnrichBatch,
    EnrichConfig,
    EnrichError,
    enrich_year,
    post_enrich_batch,
)

CONFIG = EnrichConfig(base_url="https://bp.example/", secret="s3cret")


def _client(handler) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


async def test_sends_the_contract_and_parses_the_reply():
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={
            "step": "details", "processed": 24, "not_on_tmdb": 1,
            "failures": [{"tmdb_id": 7, "error": "TMDB 500"}], "remaining": 30,
        })

    async with _client(handler) as client:
        batch = await post_enrich_batch(client, CONFIG, 2026, [3])

    (request,) = seen
    assert request.method == "POST"
    assert str(request.url) == "https://bp.example/api/internal/enrich-films"
    assert request.headers["authorization"] == "Bearer s3cret"
    assert json.loads(request.content) == {"year": 2026, "limit": 25, "skip_ids": [3]}
    assert batch == EnrichBatch(
        step="details", processed=24, not_on_tmdb=1, failures=[(7, "TMDB 500")], remaining=30
    )


async def test_non_2xx_raises():
    async with _client(lambda r: httpx.Response(401, json={"error": "Unauthorized"})) as client:
        with pytest.raises(httpx.HTTPStatusError):
            await post_enrich_batch(client, CONFIG, 2026, [])


async def test_unknown_step_raises():
    reply = {"step": "later", "processed": 0, "not_on_tmdb": 0, "failures": [], "remaining": 0}
    async with _client(lambda r: httpx.Response(200, json=reply)) as client:
        with pytest.raises(ValueError):
            await post_enrich_batch(client, CONFIG, 2026, [])


def _scripted(replies: list[dict], bodies: list[dict]):
    def handler(request: httpx.Request) -> httpx.Response:
        bodies.append(json.loads(request.content))
        return httpx.Response(200, json=replies.pop(0))
    return handler


def _reply(step, processed=0, failures=(), remaining=0):
    return {"step": step, "processed": processed, "not_on_tmdb": 0,
            "failures": [{"tmdb_id": i, "error": "x"} for i in failures], "remaining": remaining}


async def test_enrich_year_skips_failed_ids_and_ends_on_done():
    bodies: list[dict] = []
    replies = [_reply("details", 24, failures=[42], remaining=1), _reply("dates", 2), _reply("done")]
    async with _client(_scripted(replies, bodies)) as client:
        steps = [b.step async for b in enrich_year(client, CONFIG, 2026)]
    assert steps == ["details", "dates", "done"]
    assert [b["skip_ids"] for b in bodies] == [[], [42], [42]]


async def test_enrich_year_raises_when_a_batch_makes_no_progress():
    async with _client(_scripted([_reply("details", 0, remaining=9)], [])) as client:
        with pytest.raises(EnrichError, match="no progress"):
            [b async for b in enrich_year(client, CONFIG, 2026)]


async def test_enrich_year_wraps_http_errors():
    async with _client(lambda r: httpx.Response(502)) as client:
        with pytest.raises(EnrichError, match="502"):
            [b async for b in enrich_year(client, CONFIG, 2026)]


async def test_enrich_year_raises_when_remaining_stops_going_down():
    replies = [_reply("details", 1, remaining=0), _reply("details", 1, remaining=0)]
    bodies: list[dict] = []
    async with _client(_scripted(replies, bodies)) as client:
        with pytest.raises(EnrichError, match="no progress"):
            [b async for b in enrich_year(client, CONFIG, 2026)]
    assert len(bodies) == 2


async def test_enrich_year_allows_remaining_to_reset_on_a_new_step():
    replies = [_reply("details", 25, remaining=0), _reply("dates", 25, remaining=10),
               _reply("dates", 10, remaining=0), _reply("done")]
    async with _client(_scripted(replies, [])) as client:
        steps = [b.step async for b in enrich_year(client, CONFIG, 2026)]
    assert steps == ["details", "dates", "dates", "done"]
