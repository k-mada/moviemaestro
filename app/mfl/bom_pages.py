"""Parsers for Box Office Mojo daily (/date/YYYY-MM-DD/) and weekend (/weekend/YYYYWnn/)
chart pages. Columns are found by header text, so a reordered table still parses."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from html.parser import HTMLParser

_RELEASE_HREF = re.compile(r"^/release/(rl\d+)")
_PLACEHOLDERS = {"-", ""}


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
    parts: list[str] = field(default_factory=list)
    release_id: str | None = None

    @property
    def text(self) -> str:
        return " ".join("".join(self.parts).split())


class _TableParser(HTMLParser):
    """Collects the first <table>: header texts and, per body row, its cells."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.headers: list[str] = []
        self.rows: list[list[_Cell]] = []
        self.found = False
        self._done = False
        self._row: list[_Cell] | None = None
        self._cell: _Cell | None = None

    def _active(self) -> bool:
        return self.found and not self._done

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag == "table" and not self.found:
            self.found = True
        elif not self._active():
            return
        elif tag == "tr":
            self._row = []
        elif tag in ("th", "td"):
            self._cell = _Cell()
        elif tag == "a" and self._cell is not None:
            match = _RELEASE_HREF.match(dict(attrs).get("href") or "")
            if match:
                self._cell.release_id = match.group(1)

    def handle_endtag(self, tag: str) -> None:
        if not self._active():
            return
        if tag == "table":
            self._done = True
        elif tag == "th" and self._cell is not None:
            self.headers.append(self._cell.text)
            self._cell = None
        elif tag == "td" and self._cell is not None:
            if self._row is not None:
                self._row.append(self._cell)
            self._cell = None
        elif tag == "tr" and self._row:
            self.rows.append(self._row)
            self._row = None

    def handle_data(self, data: str) -> None:
        if self._cell is not None:
            self._cell.parts.append(data)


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


def _int(text: str) -> int:
    digits = text.replace("$", "").replace(",", "")
    if not digits.isdigit():
        raise BomFormatError(f"not a number: {text!r}")
    return int(digits)


def _release(cells: list[_Cell], col: int) -> tuple[str, str]:
    cell = cells[col]
    if cell.release_id is None:
        raise BomFormatError(f"release cell has no /release/ link: {cell.text!r}")
    return cell.release_id, cell.text


def _complete(parser: _TableParser, col: dict[str, int]) -> list[list[_Cell]]:
    """Body rows with every needed column; a note row spanning the table has fewer cells."""
    need = max(col.values())
    return [cells for cells in parser.rows if len(cells) > need]


def parse_daily(html: str) -> list[DailyRow]:
    """Every release on a daily chart. [] when BOM has no data for the date yet.
    A release with a placeholder ("-") total or day count is left out."""
    parser = _table(html)
    if parser is None:
        return []
    col = _columns(parser, ("Release", "To Date", "Days", "Estimated"))
    rows = []
    for cells in _complete(parser, col):
        to_date, days = cells[col["To Date"]].text, cells[col["Days"]].text
        if to_date in _PLACEHOLDERS or days in _PLACEHOLDERS:
            continue
        release_id, title = _release(cells, col["Release"])
        rows.append(
            DailyRow(
                release_id,
                title,
                _int(to_date),
                _int(days),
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
    rows = _complete(parser, col)
    if not rows:
        return None
    cells = rows[0]
    release_id, title = _release(cells, col["Release"])
    return WeekendTop(
        release_id,
        title,
        _int(cells[col["Gross"]].text),
        cells[col["Estimated"]].text == "true",
    )
