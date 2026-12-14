"""Parser for the awards calendar on Vulture's league hub (vulture.com/movies-league):
each event's name, announcement date and points per category."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date, datetime
from html.parser import HTMLParser
from typing import Literal

CALENDAR_MARKER = "See the calendar below"
CATCH_ALL = "*"

_STRONG = "\x00"
_DATE = re.compile(r"^[A-Z][a-z]+ \d{1,2}, \d{4}$")
_POINTS = re.compile(r"^(?P<rule>.+?):\s*(?P<points>\d+) points?$")
_GROUP = re.compile(r"^(?:Nomination|Win) in the following categories$")
_ANY = re.compile(r"\bany\b", re.IGNORECASE)
_ONE = re.compile(r"^(?:(?:Nomination|Win) (?:in|for)|Earn a spot on the) (?P<label>.+)$")

Kind = Literal["nominations", "winners"]


class CalendarFormatError(ValueError):
    pass


@dataclass(frozen=True)
class CalendarCategory:
    label: str
    points: int


@dataclass(frozen=True)
class CalendarEvent:
    name: str
    kind: Kind
    announced_on: date
    categories: tuple[CalendarCategory, ...]


class _ParagraphParser(HTMLParser):
    """Text lines of the <p> elements after the calendar marker, up to the next <h2>.
    Text inside <strong> is prefixed with _STRONG."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.lines: list[str] = []
        self.started = False
        self._done = False
        self._in_p = False
        self._in_strong = False
        self._line: list[str] = []

    def _flush(self) -> None:
        text = " ".join("".join(self._line).replace("﻿", "").split())
        if text.strip(_STRONG):
            self.lines.append(text)
        self._line = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if self._done:
            return
        if tag == "h2" and self.started:
            self._done = True
        elif tag == "p":
            self._in_p = True
        elif tag == "br" and self._in_p:
            self._flush()
        elif tag == "strong":
            self._in_strong = True

    def handle_endtag(self, tag: str) -> None:
        if tag == "strong":
            self._in_strong = False
        elif tag == "p" and self._in_p:
            self._in_p = False
            if self.started and not self._done:
                self._flush()
            elif CALENDAR_MARKER in "".join(self._line):
                self.started = True
            self._line = []

    def handle_data(self, data: str) -> None:
        if self._in_p and not self._done:
            self._line.append(_STRONG + data if self._in_strong and data.strip() else data)


def _identity(title: str) -> tuple[str, Kind]:
    name = title.replace("’", "'")
    if name.endswith(" Nominations"):
        return name.removesuffix(" Nominations"), "nominations"
    if name.endswith(" Shortlists"):
        return name, "nominations"
    return name, "winners"


def _rule_label(rule: str) -> str:
    if _ANY.search(rule):
        return CATCH_ALL
    one = _ONE.match(rule)
    if not one:
        raise CalendarFormatError(f"unrecognised points line: {rule!r}")
    return one.group("label")


def parse_calendar(html: str) -> list[CalendarEvent]:
    parser = _ParagraphParser()
    parser.feed(html)
    if not parser.started:
        raise CalendarFormatError("awards calendar not found")

    events: list[CalendarEvent] = []
    title: str | None = None
    announced: date | None = None
    categories: dict[str, int] = {}
    group_points: int | None = None

    def finish() -> None:
        if title is None:
            return
        if announced is None or not categories:
            raise CalendarFormatError(f"event {title!r} has no date or no categories")
        name, kind = _identity(title)
        cats = tuple(CalendarCategory(label, pts) for label, pts in categories.items())
        events.append(CalendarEvent(name, kind, announced, cats))

    for raw in parser.lines:
        line = raw.replace(_STRONG, "").strip()
        if raw.startswith(_STRONG) and not line.startswith("➼"):
            finish()
            title = line
            announced, categories, group_points = None, {}, None
        elif title is None or line == "—" or line.startswith("("):
            continue
        elif _DATE.match(line):
            announced = datetime.strptime(line, "%B %d, %Y").date()
        elif line.startswith("➼"):
            if group_points is None:
                raise CalendarFormatError(f"category {line!r} outside a points group in {title!r}")
            categories[line.removeprefix("➼").strip()] = group_points
        elif points := _POINTS.match(line):
            rule, value = points.group("rule").strip(), int(points.group("points"))
            if _GROUP.match(rule):
                group_points = value
            else:
                group_points = None
                categories[_rule_label(rule)] = value
        else:
            raise CalendarFormatError(f"unrecognised line in {title!r}: {line!r}")
    finish()

    if not events:
        raise CalendarFormatError("awards calendar has no events")
    return events
