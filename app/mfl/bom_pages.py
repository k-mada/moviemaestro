"""Parsers for Box Office Mojo daily (/date/YYYY-MM-DD/) and weekend (/weekend/YYYYWnn/)
chart pages. Columns are found by header text, so a reordered table still parses."""

from __future__ import annotations

import re
from dataclasses import dataclass
from html.parser import HTMLParser

_RELEASE_HREF = re.compile(r"^/release/(rl\d+)")


class BomFormatError(ValueError):
    pass


@dataclass(frozen=True)
class DailyRow:
    release_id: str
    title: str
    gross_to_date: int
    days: int
    is_estimate: bool


@dataclass(frozen=True)
class WeekendTop:
    release_id: str
    title: str
    weekend_gross: int
    is_estimate: bool


@dataclass
class _Cell:
    text: str
    release_id: str | None


class _TableParser(HTMLParser):
    """Collects the first <table>: header texts and, per body row, its cells."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.headers: list[str] = []
        self.rows: list[list[_Cell]] = []
        self.found = False
        self._depth = 0
        self._cell: list[str] | None = None
        self._cell_release: str | None = None
        self._in_th = False
        self._row: list[_Cell] | None = None

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag == "table":
            if self.found and self._depth == 0:
                return
            self.found = True
            self._depth += 1
            return
        if self._depth == 0:
            return
        if tag == "tr":
            self._row = []
        elif tag in ("th", "td"):
            self._in_th = tag == "th"
            self._cell, self._cell_release = [], None
        elif tag == "a" and self._cell is not None:
            match = _RELEASE_HREF.match(dict(attrs).get("href") or "")
            if match:
                self._cell_release = match.group(1)

    def handle_endtag(self, tag: str) -> None:
        if self._depth == 0:
            return
        if tag == "table":
            self._depth -= 1
        elif tag in ("th", "td") and self._cell is not None:
            text = " ".join("".join(self._cell).split())
            if self._in_th:
                self.headers.append(text)
            elif self._row is not None:
                self._row.append(_Cell(text, self._cell_release))
            self._cell = None
        elif tag == "tr" and self._row:
            self.rows.append(self._row)
            self._row = None

    def handle_data(self, data: str) -> None:
        if self._cell is not None:
            self._cell.append(data)


def _table(html: str) -> _TableParser | None:
    parser = _TableParser()
    parser.feed(html)
    parser.close()
    return parser if parser.found else None


def _columns(parser: _TableParser, required: tuple[str, ...]) -> dict[str, int]:
    index = {name: i for i, name in enumerate(parser.headers)}
    missing = [name for name in required if name not in index]
    if missing:
        raise BomFormatError(f"missing column(s) {missing}; headers were {parser.headers}")
    return index


def _money(text: str) -> int:
    digits = text.replace("$", "").replace(",", "")
    if not digits.isdigit():
        raise BomFormatError(f"not a dollar amount: {text!r}")
    return int(digits)


def _int(text: str) -> int:
    digits = text.replace(",", "")
    if not digits.isdigit():
        raise BomFormatError(f"not a number: {text!r}")
    return int(digits)


def _release(cells: list[_Cell], col: int) -> tuple[str, str]:
    cell = cells[col]
    if cell.release_id is None:
        raise BomFormatError(f"release cell has no /release/ link: {cell.text!r}")
    return cell.release_id, cell.text


def parse_daily(html: str) -> list[DailyRow]:
    """Every release on a daily chart. [] when BOM has no data for the date yet."""
    parser = _table(html)
    if parser is None:
        return []
    col = _columns(parser, ("Release", "To Date", "Days", "Estimated"))
    rows = []
    for cells in parser.rows:
        release_id, title = _release(cells, col["Release"])
        rows.append(
            DailyRow(
                release_id,
                title,
                _money(cells[col["To Date"]].text),
                _int(cells[col["Days"]].text),
                cells[col["Estimated"]].text == "true",
            )
        )
    return rows


def parse_weekend_top(html: str) -> WeekendTop | None:
    """The No. 1 release of a weekend chart (its first body row). None with no data."""
    parser = _table(html)
    if parser is None or not parser.rows:
        return None
    col = _columns(parser, ("Release", "Gross", "Estimated"))
    cells = parser.rows[0]
    release_id, title = _release(cells, col["Release"])
    return WeekendTop(
        release_id,
        title,
        _money(cells[col["Gross"]].text),
        cells[col["Estimated"]].text == "true",
    )
