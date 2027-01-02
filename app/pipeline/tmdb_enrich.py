"""Client for bpdiscord's POST /api/internal/enrich-films.

TMDB enrichment lives in bpdiscord (TypeScript). The refresh worker drives it in
short batches so each request fits a serverless timeout and the job can report
progress and honor a cancel between batches.
"""

from __future__ import annotations

from contextlib import AbstractAsyncContextManager, nullcontext
from dataclasses import dataclass

import httpx

ENRICH_PATH = "/api/internal/enrich-films"
BATCH_LIMIT = 25
TIMEOUT_SECONDS = 120.0
STEPS = ("details", "dates", "done")


@dataclass(frozen=True)
class EnrichConfig:
    base_url: str
    secret: str


@dataclass
class EnrichBatch:
    step: str
    processed: int
    not_on_tmdb: int
    failures: list[tuple[int, str]]
    remaining: int


def open_client(http: httpx.AsyncClient | None) -> AbstractAsyncContextManager[httpx.AsyncClient]:
    return nullcontext(http) if http is not None else httpx.AsyncClient()


async def post_enrich_batch(
    http: httpx.AsyncClient,
    config: EnrichConfig,
    year: int,
    skip_ids: list[int],
    limit: int = BATCH_LIMIT,
) -> EnrichBatch:
    """One batch for one diary year. Raises httpx.HTTPError on a transport error or
    a non-2xx reply, and KeyError/TypeError/ValueError on a reply off the contract."""
    resp = await http.post(
        config.base_url.rstrip("/") + ENRICH_PATH,
        json={"year": year, "limit": limit, "skip_ids": skip_ids},
        headers={"Authorization": f"Bearer {config.secret}"},
        timeout=TIMEOUT_SECONDS,
    )
    resp.raise_for_status()
    body = resp.json()
    step = body["step"]
    if step not in STEPS:
        raise ValueError(f"unknown enrichment step {step!r}")
    return EnrichBatch(
        step=step,
        processed=int(body["processed"]),
        not_on_tmdb=int(body.get("not_on_tmdb", 0)),
        failures=[(int(f["tmdb_id"]), str(f["error"])) for f in body.get("failures") or []],
        remaining=int(body["remaining"]),
    )
