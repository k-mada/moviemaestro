"""Tests for the Vulture hub awards-calendar parser (app/mfl/award_calendar.py)."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

from app.mfl.award_calendar import CalendarFormatError, parse_calendar

CALENDAR = (Path(__file__).parent / "fixtures" / "vulture_hub_calendar.html").read_text()


def _event(name: str, kind: str):
    return next(e for e in parse_calendar(CALENDAR) if (e.name, e.kind) == (name, kind))


def _points(name: str, kind: str) -> dict[str, int]:
    return {c.label: c.points for c in _event(name, kind).categories}


def test_parses_every_event():
    events = parse_calendar(CALENDAR)

    assert len(events) >= 26
    first = events[0]
    assert (first.name, first.kind, first.announced_on) == (
        "Gotham Awards",
        "nominations",
        date(2026, 10, 27),
    )
    assert _event("The Oscars", "winners").announced_on == date(2027, 3, 14)


def test_gotham_nomination_points():
    points = _points("Gotham Awards", "nominations")

    assert points["Best Feature"] == 15
    assert points["Best Screenplay"] == 10


def test_single_category_line_and_catch_all():
    assert _points("AARP Movies for Grownups Awards", "nominations") == {
        "Best Movie for Grown-ups": 10,
        "*": 5,
    }


def test_any_category_win_is_catch_all():
    assert _points("Directors Guild Awards", "winners") == {"*": 30}


def test_shortlist_and_top_ten_lines():
    assert _points("Oscar Shortlists", "nominations") == {"*": 5}
    assert _points("National Board of Review Awards", "winners")["Top 10 Best Films List"] == 15


def test_curly_apostrophe_is_normalised():
    assert _event("Critics' Choice Awards", "nominations").announced_on == date(2026, 12, 4)


def test_oscars_best_picture_line():
    assert _points("The Oscars", "winners")["Best Picture"] == 100


def test_missing_calendar_raises():
    with pytest.raises(CalendarFormatError):
        parse_calendar("<html></html>")
