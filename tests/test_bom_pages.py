"""Tests for the Box Office Mojo page parsers (app/mfl/bom_pages.py)."""

from __future__ import annotations

from pathlib import Path

import pytest

from app.mfl.bom_pages import BomFormatError, DailyRow, WeekendTop, parse_daily, parse_weekend_top

FIXTURES = Path(__file__).parent / "fixtures"
DAILY = (FIXTURES / "bom_daily_2026-11-29.html").read_text()
WEEKEND = (FIXTURES / "bom_weekend_2026W48.html").read_text()
HUNGER_GAMES = "The Hunger Games: Sunrise on the Reaping"


def test_parse_daily_reads_to_date_and_release():
    rows = parse_daily(DAILY)

    assert len(rows) == 3
    assert rows[0] == DailyRow("rl2490269697", HUNGER_GAMES, 231195915, 10, False)


def test_parse_daily_no_table_is_empty():
    assert parse_daily("<html><body>No data</body></html>") == []


def test_parse_daily_missing_header_raises():
    with pytest.raises(BomFormatError, match="To Date"):
        parse_daily(DAILY.replace(">To Date<", ">Cumulative<"))


def test_parse_weekend_top():
    assert parse_weekend_top(WEEKEND) == WeekendTop("rl2490269697", HUNGER_GAMES, 56222186, False)


def test_parse_weekend_no_table_is_none():
    assert parse_weekend_top("<html><body>No data available.</body></html>") is None


def test_title_entities_unescaped():
    html = DAILY.replace(f">{HUNGER_GAMES}<", ">Tom &amp; Jerry<")

    assert parse_daily(html)[0].title == "Tom & Jerry"


def test_estimated_flag_read_from_its_column():
    first_row_end = DAILY.index("</tr>", DAILY.index("rl2490269697"))
    last_cell = DAILY.rindex('hidden">false</td>', 0, first_row_end)
    html = DAILY[:last_cell] + 'hidden">true</td>' + DAILY[last_cell + len('hidden">false</td>') :]

    assert parse_daily(html)[0].is_estimate is True


def test_short_row_is_skipped():
    note = '<tr><td colspan="13">Estimates updated Monday</td></tr>'
    html = DAILY.replace("</table>", note + "</table>")

    assert len(parse_daily(html)) == 3


def test_row_with_placeholder_to_date_is_skipped():
    html = DAILY.replace(">$231,195,915<", ">-<", 1)

    rows = parse_daily(html)
    assert len(rows) == 2 and all(r.release_id != "rl2490269697" for r in rows)
