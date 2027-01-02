"""Client for bpdiscord's POST /api/internal/enrich-films.

TMDB enrichment lives in bpdiscord (TypeScript). The refresh worker drives it in
short batches so each request fits a serverless timeout and the job can report
progress and honor a cancel between batches.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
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


class EnrichError(Exception):
    """One diary year's enrichment stopped: a failed or off-contract reply, or no progress."""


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


async def enrich_year(
    http: httpx.AsyncClient, config: EnrichConfig, year: int
) -> AsyncIterator[EnrichBatch]:
    """Yields each batch for `year` until bpdiscord reports `done`. Failed ids go back
    as skip_ids, so none is asked for twice."""
    skip_ids: list[int] = []
    previous: EnrichBatch | None = None
    while True:
        try:
            batch = await post_enrich_batch(http, config, year, skip_ids)
        except (httpx.HTTPError, KeyError, TypeError, ValueError) as e:
            raise EnrichError(f"{type(e).__name__}: {e}") from e
        skip_ids.extend(tmdb_id for tmdb_id, _ in batch.failures)
        yield batch
        if batch.step == "done":
            return
        # Ids handled without an error can stay eligible (a planner bug on the
        # bpdiscord side); a step whose remaining count stops falling never ends.
        stalled = (
            previous is not None
            and previous.step == batch.step
            and batch.remaining >= previous.remaining
        )
        if stalled or (batch.processed == 0 and not batch.failures):
            raise EnrichError(f"no progress in step {batch.step}")
        previous = batch
