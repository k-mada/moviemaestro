"""Parser for Wikipedia award pages laid out as `{{Award category|…}}` tables: one row
per nominee bullet, with the italic film, and the win marked by bold or ‡."""

from __future__ import annotations

import re
from dataclasses import dataclass

_CATEGORY = re.compile(r"\{\{\s*Award category\s*\|(?P<args>.*?)\}\}", re.IGNORECASE)
_REF = re.compile(r"<ref[^>]*/>|<ref[^>]*>.*?</ref>", re.IGNORECASE)
_TAG = re.compile(r"<[^>]+>")
_LINK = re.compile(r"\[\[(?:[^|\]]*\|)?([^\]]*)\]\]")
_ONLY_LINK = re.compile(r"^\[\[(?P<target>[^|\]]+)(?:\|[^\]]*)?\]\]$")
_ITALIC = re.compile(r"(?<!')''(?!')(?P<body>.+?)(?<!')''(?!'')")
_FILM_SUFFIX = re.compile(r"\s*\([^)]*\bfilm\)$")
_ILL = re.compile(r"\{\{\s*ill\|(?P<target>[^|}]+)(?P<rest>[^}]*)\}\}", re.IGNORECASE)
_ILL_LT = re.compile(r"\|lt=(?P<lt>[^|}]+)")
_DAGGER = re.compile(r"\{\{\s*(?:double-dagger|dagger|‡)\s*\}\}", re.IGNORECASE)
_NAME_TEMPLATE = re.compile(r"\{\{\s*(?:sortname|nowrap)\|(?P<args>[^{}]*)\}\}", re.IGNORECASE)
_WIN_MARK = "‡"
_BOLD = "'''"

# Event name (as parse_calendar names it) → Wikipedia page, 2026-27 season. Critics groups
# and Oscar Shortlists are absent: their pages use other layouts, so results are manual.
WIKI_PAGES: dict[str, str] = {
    "Gotham Awards": "Gotham Independent Film Awards 2026",
    "AARP Movies for Grownups Awards": "26th AARP Movies for Grownups Awards",
    "Film Independent Spirit Awards": "42nd Independent Spirit Awards",
    "Critics' Choice Awards": "32nd Critics' Choice Awards",
    "Golden Globe Awards": "84th Golden Globe Awards",
    "Actor Awards": "33rd Actor Awards",
    "Directors Guild Awards": "79th Directors Guild of America Awards",
    "Producers Guild Awards": "38th Producers Guild of America Awards",
    "Writers Guild Awards": "79th Writers Guild of America Awards",
    "BAFTA Awards": "80th British Academy Film Awards",
    "Oscar": "99th Academy Awards",
    "The Oscars": "99th Academy Awards",
}


@dataclass(frozen=True)
class WikiNominee:
    category: str
    nominee_text: str
    film_title: str | None
    film_link: str | None
    is_win: bool


def _strip_templates(text: str) -> str:
    out: list[str] = []
    depth = i = 0
    while i < len(text):
        pair = text[i : i + 2]
        if pair == "{{":
            depth += 1
            i += 2
        elif pair == "}}" and depth:
            depth -= 1
            i += 2
        else:
            if not depth:
                out.append(text[i])
            i += 1
    return "".join(out)


def _name_text(match: re.Match[str]) -> str:
    parts = [p for p in match.group("args").split("|") if p and "=" not in p]
    return " ".join(parts[:2])


def _cell_content(line: str) -> str:
    """The text after a cell's attributes: `| attrs | content` or `| content`."""
    depth = 0
    for i, ch in enumerate(line[1:], start=1):
        if ch in "[{":
            depth += 1
        elif ch in "]}":
            depth = max(0, depth - 1)
        elif ch == "|" and depth == 0:
            return line[i + 1 :].strip()
    return line[1:].strip()


def _ill_to_link(match: re.Match[str]) -> str:
    target = match.group("target").strip()
    label = _ILL_LT.search(match.group("rest"))
    return f"[[{target}|{label.group('lt').strip()}]]" if label else f"[[{target}]]"


def _header_labels(line: str) -> list[str]:
    cells = _LINK.sub(r"\1", line.lstrip("!")).split("!!")
    return [_plain(cell.split("|")[-1]) for cell in cells]


def _plain(text: str) -> str:
    return " ".join(_LINK.sub(r"\1", text).replace("''", "").replace(_WIN_MARK, "").split())


def _category_name(args: str) -> str:
    return _plain(_LINK.sub(r"\1", args).split("|")[-1])


def _nominee(category: str, line: str) -> WikiNominee:
    body = _REF.sub("", line.lstrip("*"))
    body = _NAME_TEMPLATE.sub(_name_text, _DAGGER.sub(_WIN_MARK, _ILL.sub(_ill_to_link, body)))
    body = _strip_templates(body).strip()
    is_win = body.startswith(_BOLD) or _WIN_MARK in body
    if body.startswith(_BOLD):
        last = body.rfind(_BOLD)
        body = body[len(_BOLD) : last] + body[last + len(_BOLD) :] if last > 0 else body[3:]
    body = _TAG.sub("", body)
    film_title = film_link = None
    if italic := _ITALIC.search(body):
        film = italic.group("body").strip()
        film_title = _plain(film) or None
        only = _ONLY_LINK.match(film)
        target = only.group("target") if only else film_title
        film_link = _FILM_SUFFIX.sub("", target).strip() if target else None
    return WikiNominee(category, _plain(body), film_title, film_link, is_win)


def parse_award_tables(wikitext: str) -> list[WikiNominee]:
    """Reads two layouts: a `{{Award category}}` at the top of each cell, or a row of
    `!` headers whose cells follow in order. Rows with no film are dropped."""
    rows: list[WikiNominee] = []
    seen: set[tuple[str, str]] = set()
    category: str | None = None
    headers: list[str] = []
    new_header_row = True
    cell = -1
    for line in wikitext.splitlines():
        stripped = line.strip()
        if found := _CATEGORY.search(stripped):
            category = _category_name(found.group("args"))
        elif stripped.startswith(("{|", "|}")):
            category, headers, new_header_row, cell = None, [], True, -1
        elif stripped.startswith("|-"):
            new_header_row, cell = True, -1
        elif stripped.startswith("!"):
            labels = _header_labels(stripped)
            headers = labels if new_header_row else headers + labels
            new_header_row = False
            category = None
        elif stripped.startswith("|"):
            cell += 1
            category = headers[cell] if cell < len(headers) else None
            stripped = _cell_content(stripped)
        if category and stripped.startswith(("*", _BOLD)):
            row = _nominee(category, stripped)
            if row.film_title and (category, row.nominee_text) not in seen:
                seen.add((category, row.nominee_text))
                rows.append(row)
    return rows
