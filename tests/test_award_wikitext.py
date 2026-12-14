"""Tests for the Wikipedia award-table parser (app/mfl/award_wikitext.py)."""

from __future__ import annotations

from pathlib import Path

from app.mfl.award_wikitext import WikiNominee, parse_award_tables

FIXTURES = Path(__file__).parent / "fixtures"
GLOBES = (FIXTURES / "wiki_84th_golden_globe_awards.wikitext").read_text()
CRITICS = (FIXTURES / "wiki_32nd_critics_choice_awards.wikitext").read_text()
OSCARS = (FIXTURES / "wiki_98th_academy_awards.wikitext").read_text()
SPIRIT = (FIXTURES / "wiki_42nd_independent_spirit_awards.wikitext").read_text()
DGA = (FIXTURES / "wiki_78th_directors_guild_awards.wikitext").read_text()


def _category(rows: list[WikiNominee], name: str) -> list[WikiNominee]:
    return [r for r in rows if r.category == name]


def _cell(category: str, *lines: str) -> str:
    body = "\n".join(lines)
    head = f"{{{{Award category|#EEE|[[X|{category}]]}}}}"
    return f'{{| class="wikitable"\n|-\n| {head}\n{body}\n|}}\n'


def test_globe_drama_picture_nominees():
    drama = _category(parse_award_tables(GLOBES), "Best Motion Picture – Drama")

    assert len(drama) >= 5
    assert all(r.film_title for r in drama)
    assert not any(r.is_win for r in drama)
    assert drama[0].film_title == "All of a Sudden"
    assert drama[0].film_link == "All of a Sudden"


def test_oscars_winner_is_bold():
    picture = _category(parse_award_tables(OSCARS), "Best Picture")

    winners = [r for r in picture if r.is_win]
    assert len(winners) == 1
    assert winners[0].film_title == "One Battle After Another"
    assert len(picture) == 10


def test_acting_line_takes_film_not_person():
    actor = _category(parse_award_tables(CRITICS), "Best Actor")

    assert actor[0].nominee_text.startswith("Matt Damon")
    assert actor[0].film_title == "The Odyssey"
    assert actor[0].film_link == "The Odyssey"


def test_link_target_drops_film_suffix():
    [row] = parse_award_tables(_cell("Best Picture", "* ''[[Ebenezer (2026 film)|Ebenezer]]''"))

    assert (row.film_title, row.film_link) == ("Ebenezer", "Ebenezer")


def test_plain_link_and_display_differ():
    [row] = parse_award_tables(
        _cell("Best Picture", "* ''[[Ebenezer: A Christmas Carol|Ebenezer]]''")
    )

    assert (row.film_title, row.film_link) == ("Ebenezer", "Ebenezer: A Christmas Carol")


def test_efn_footnote_removed():
    rows = parse_award_tables(CRITICS)

    assert rows
    assert not any("efn" in r.nominee_text or "<ref" in r.nominee_text for r in rows)
    assert not any("{{" in r.nominee_text or "[[" in r.nominee_text for r in rows)


def test_duplicate_lines_in_a_category_are_dropped():
    rows = parse_award_tables(_cell("Best Picture", "* ''Hamnet''", "* ''Hamnet''"))

    assert len(rows) == 1


def test_header_row_table_maps_cells_to_headers():
    rows = parse_award_tables(SPIRIT)

    feature = _category(rows, "Best Feature")
    director = _category(rows, "Best Director")
    assert feature and director
    assert feature[0].film_title == "Club Kid"
    assert any(r.film_title == "The Invite" and "Olivia Wilde" in r.nominee_text for r in director)


def test_unbulleted_bold_line_is_the_winner():
    feature = _category(parse_award_tables(DGA), "Feature Film")

    winners = [r for r in feature if r.is_win]
    assert [w.film_title for w in winners] == ["One Battle After Another"]
    assert len(feature) == 5


def test_template_title_is_not_a_win():
    line = (
        "* ''{{ill|The House of the Spirits (TV series)|lt=The House of the Spirits|es|La casa}}''"
        " ([[Prime Video]])"
    )
    [row] = parse_award_tables(_cell("Best Series", line))

    assert not row.is_win
    assert row.film_title == "The House of the Spirits"
    assert row.film_link == "The House of the Spirits (TV series)"


def test_rows_without_a_film_are_dropped():
    assert parse_award_tables(_cell("Best Picture", "* – , producers", "* TBA")) == []


def test_stub_page_is_empty():
    assert parse_award_tables("'''The 99th Academy Awards''' will honor films…") == []


def test_wiki_pages_name_calendar_events():
    from app.mfl.award_calendar import parse_calendar
    from app.mfl.award_wikitext import WIKI_PAGES

    calendar = (FIXTURES / "vulture_hub_calendar.html").read_text()
    names = {e.name for e in parse_calendar(calendar)}
    assert set(WIKI_PAGES) <= names


def test_dagger_template_marks_a_win():
    line = "* {{sortname|Paul Thomas|Anderson}} – ''[[One Battle After Another]]'' {{double-dagger}}"
    [row] = parse_award_tables(_cell("Best Director", line))

    assert row.is_win
    assert row.nominee_text.startswith("Paul Thomas Anderson")


def test_sortname_nominees_for_one_film_both_count():
    rows = parse_award_tables(
        _cell("Best Actor", "* {{sortname|A|B}} – ''[[Film X]]''", "* {{sortname|C|D}} – ''[[Film X]]''")
    )

    assert len(rows) == 2


def test_inline_cell_content_in_a_header_table():
    table = (
        '{| class="wikitable"\n! [[X|Best Picture]]\n|-\n'
        "| '''''[[Hamnet]]'''''\n* ''[[Other]]''\n|}\n"
    )
    rows = parse_award_tables(table)

    assert [(r.film_title, r.is_win) for r in rows] == [("Hamnet", True), ("Other", False)]


def test_possessive_after_the_title_keeps_the_film():
    [row] = parse_award_tables(_cell("Best Actor", "* [[Actor B]] – ''[[Film]]'''s Hero"))

    assert row.film_title == "Film"
