"""Parsing for Vulture's Movie Fantasy League leaderboard feed. Pure: no network or DB."""

from __future__ import annotations

import csv
import gzip
import hashlib
import json
import re
import zlib
from dataclasses import dataclass, field
from datetime import date, datetime

FEED_URL = "https://www.vulture.com/static/leaderboard/production/cmuec30my000h3b7egrtm2p6h.json"
HUB_URL = "https://www.vulture.com/movies-league"

_GZIP_MAGIC = b"\x1f\x8b"
_HUB_UPDATED = re.compile(r"Leaderboard.*?Updated\s+([A-Z][a-z]+ \d{1,2}, \d{4})", re.S)


class FeedFormatError(ValueError):
    pass


@dataclass(frozen=True)
class FeedRow:
    display_name: str
    league_name: str | None
    score: int
    ranking: int | None
    films: tuple[str, ...]
    is_vulture_staff: bool
    is_podcaster: bool


@dataclass(frozen=True)
class ParsedFeed:
    rows: tuple[FeedRow, ...]
    skipped: int
    content_hash: str
    decoded: bytes = field(repr=False)


def _split_films(movies: object) -> tuple[str, ...]:
    if not isinstance(movies, str):
        return ()
    titles = (t.strip() for t in next(csv.reader([movies], skipinitialspace=True), []))
    return tuple(sorted({t for t in titles if t}))


def _as_int(value: object) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    return None


def _parse_row(item: object) -> FeedRow | None:
    if not isinstance(item, dict):
        return None
    name = item.get("displayName")
    if not isinstance(name, str) or not name.strip():
        return None
    league = item.get("leagueName")
    score = _as_int(item.get("score"))
    if score is None:
        return None
    raw_ranking = item.get("ranking")
    ranking = _as_int(raw_ranking)
    if raw_ranking is not None and ranking is None:
        return None
    return FeedRow(
        display_name=name,
        league_name=(league.strip() or None) if isinstance(league, str) else None,
        score=score,
        ranking=ranking,
        films=_split_films(item.get("movies")),
        is_vulture_staff=item.get("isVultureStaff") is True,
        is_podcaster=item.get("isPodcaster") is True,
    )


def parse_feed(raw: bytes) -> ParsedFeed:
    try:
        decoded = gzip.decompress(raw) if raw.startswith(_GZIP_MAGIC) else raw
        data = json.loads(decoded)
    except (OSError, EOFError, ValueError, zlib.error) as exc:
        raise FeedFormatError(f"feed is not valid JSON: {exc}") from exc
    if not isinstance(data, list):
        raise FeedFormatError("feed top level is not a list")
    rows: list[FeedRow] = []
    skipped = 0
    for item in data:
        try:
            row = _parse_row(item)
        except (TypeError, ValueError, csv.Error):
            row = None
        if row is None:
            skipped += 1
        else:
            rows.append(row)
    return ParsedFeed(tuple(rows), skipped, hashlib.sha256(decoded).hexdigest(), decoded)


def parse_long_date(text: str) -> date | None:
    """Parses Vulture's "December 3, 2026" dates; None for anything else."""
    try:
        return datetime.strptime(text.strip(), "%B %d, %Y").date()
    except ValueError:
        return None


def parse_hub_updated_on(html: str) -> date | None:
    match = _HUB_UPDATED.search(html)
    return parse_long_date(match.group(1)) if match else None
