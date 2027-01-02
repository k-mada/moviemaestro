"""Tests for app/pipeline/tmdb_enrich.py: the wire contract with bpdiscord's
POST /api/internal/enrich-films. The phase loop is tested in test_orchestrator.py."""

from __future__ import annotations

import json

import httpx
import pytest

from app.pipeline.tmdb_enrich import EnrichBatch, EnrichConfig, post_enrich_batch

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
