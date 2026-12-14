"""Parser for the awards calendar on Vulture's league hub (vulture.com/movies-league):
each event's name, announcement date and points per category."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date
from html.parser import HTMLParser
from typing import Literal

from app.mfl.vulture_feed import parse_long_date

CALENDAR_MARKER = "See the calendar below"
CATCH_ALL = "*"

_BOLD_TAGS = {"strong", "b"}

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
    """`(starts_bold, text)` for each line of the <p> elements after the calendar marker,
    up to the end of the section that holds the calendar (or the next <h2>)."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.lines: list[tuple[bool, str]] = []
        self.phase: Literal["before", "in", "after"] = "before"
        self._in_p = False
        self._in_strong = False
        self._line: list[str] = []
        self._bold_start: bool | None = None

    def _flush(self) -> None:
        text = " ".join("".join(self._line).replace("\ufeff", "").replace("\u2019", "'").split())
        if text:
            self.lines.append((bool(self._bold_start), text))
        self._line, self._bold_start = [], None

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if self.phase == "after":
            return
        if tag == "h2" and self.phase == "in":
            self.phase = "after"
        elif tag == "p":
            self._in_p = True
        elif tag == "br" and self._in_p and self.phase == "in":
            self._flush()
        elif tag in _BOLD_TAGS:
            self._in_strong = True

    def handle_endtag(self, tag: str) -> None:
        if tag in _BOLD_TAGS:
            self._in_strong = False
        elif tag == "section" and self.phase == "in":
            self.phase = "after"
        elif tag == "p" and self._in_p:
            self._in_p = False
            if self.phase == "in":
                self._flush()
            elif self.phase == "before" and CALENDAR_MARKER in "".join(self._line):
                self.phase = "in"
            self._line, self._bold_start = [], None

    def handle_data(self, data: str) -> None:
        if not self._in_p or self.phase == "after":
            return
        if self._bold_start is None and data.replace("\ufeff", "").strip():
            self._bold_start = self._in_strong
        self._line.append(data)


def _identity(name: str) -> tuple[str, Kind]:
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
    if parser.phase == "before":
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

    def add(label: str, value: int) -> None:
        if label in categories:
            raise CalendarFormatError(f"label {label!r} appears twice in {title!r}")
        categories[label] = value

    for bold, line in parser.lines:
        if bold and not line.startswith("➼"):
            finish()
            title = line
            announced, categories, group_points = None, {}, None
        elif title is None or line == "—" or line.startswith("("):
            continue
        elif (on := parse_long_date(line)) is not None:
            announced = on
        elif line.startswith("➼"):
            if group_points is None:
                raise CalendarFormatError(f"category {line!r} outside a points group in {title!r}")
            add(line.removeprefix("➼").strip(), group_points)
        elif points := _POINTS.match(line):
            rule, value = points.group("rule").strip(), int(points.group("points"))
            if _GROUP.match(rule):
                group_points = value
            else:
                group_points = None
                add(_rule_label(rule), value)
        else:
            raise CalendarFormatError(f"unrecognised line in {title!r}: {line!r}")
    finish()

    if not events:
        raise CalendarFormatError("awards calendar has no events")
    return events
