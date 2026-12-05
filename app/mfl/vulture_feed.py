"""Parsing for Vulture's Movie Fantasy League leaderboard feed. Pure: no network or DB."""

from __future__ import annotations

import csv
import gzip
import hashlib
import json
import re
import zlib
from dataclasses import dataclass
from datetime import date, datetime

FEED_URL = "https://www.vulture.com/static/leaderboard/production/cmuec30my000h3b7egrtm2p6h.json"
HUB_URL = "https://www.vulture.com/movies-league"
WAYBACK_URL_TEMPLATE = "https://web.archive.org/web/{timestamp}id_/{feed_url}"

_GZIP_MAGIC = b"\x1f\x8b"
_HUB_UPDATED = re.compile(r"Leaderboard.*?Updated\s+([A-Z][a-z]+ \d{1,2}, \d{4})", re.S)


class FeedFormatError(ValueError):
    pass


@dataclass(frozen=True)
class WaybackCapture:
    timestamp: str
    vulture_updated_on: date

    @property
    def url(self) -> str:
        return WAYBACK_URL_TEMPLATE.format(timestamp=self.timestamp, feed_url=FEED_URL)


WAYBACK_CAPTURES: tuple[WaybackCapture, ...] = (
    WaybackCapture("20261023083412", date(2026, 10, 20)),
    WaybackCapture("20261118122924", date(2026, 11, 17)),
    WaybackCapture("20261125164555", date(2026, 11, 24)),
)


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
    rows: list[FeedRow]
    skipped: int
    content_hash: str
    decoded: bytes


def _split_films(movies: object) -> tuple[str, ...]:
    if not isinstance(movies, str):
        return ()
    titles = (t.strip() for t in next(csv.reader([movies], skipinitialspace=True), []))
    return tuple(sorted(t for t in titles if t))


def _parse_row(item: object) -> FeedRow | None:
    if not isinstance(item, dict):
        return None
    name = item.get("displayName")
    if not isinstance(name, str) or not name.strip():
        return None
    league = item.get("leagueName")
    ranking = item.get("ranking")
    return FeedRow(
        display_name=name,
        league_name=(league.strip() or None) if isinstance(league, str) else None,
        score=int(item.get("score") or 0),
        ranking=int(ranking) if ranking is not None else None,
        films=_split_films(item.get("movies")),
        is_vulture_staff=bool(item.get("isVultureStaff")),
        is_podcaster=bool(item.get("isPodcaster")),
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
    return ParsedFeed(rows, skipped, hashlib.sha256(decoded).hexdigest(), decoded)


def parse_hub_updated_on(html: str) -> date | None:
    match = _HUB_UPDATED.search(html)
    if not match:
        return None
    try:
        return datetime.strptime(match.group(1), "%B %d, %Y").date()
    except ValueError:
        return None
