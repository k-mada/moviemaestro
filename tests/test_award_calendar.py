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


def _hub(body: str) -> str:
    return (
        "<p><strong>How it works</strong><br/>Pick ten films.</p>"
        "<p>Points for nominations and wins. See the calendar below<br/>for points.</p>"
        f'<section class="accordion">{body}</section>'
        "<p>Good luck to all players.</p><h2>Leaderboard</h2>"
    )


GOTHAM = (
    "<p><b>Gotham Awards Nominations</b><br/><em>October 27, 2026</em></p>"
    "<p>Nomination in the following categories: 10 points<br/>➼ Children’s Film</p>"
)


def test_text_outside_the_calendar_is_ignored():
    [event] = parse_calendar(_hub(GOTHAM))

    assert (event.name, event.announced_on) == ("Gotham Awards", date(2026, 10, 27))


def test_b_tag_marks_a_title_and_labels_use_straight_apostrophes():
    [event] = parse_calendar(_hub(GOTHAM))

    assert event.categories[0].label == "Children's Film"


def test_label_twice_in_one_event_raises():
    body = GOTHAM + "<p>Nomination in any category: 5 points</p><p>Win in any category: 9 points</p>"
    with pytest.raises(CalendarFormatError):
        parse_calendar(_hub(body))
