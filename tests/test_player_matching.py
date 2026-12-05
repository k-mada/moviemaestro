"""Unit tests for Vulture feed player matching (app/mfl/player_matching.py)."""

from __future__ import annotations

import time

from app.mfl.player_matching import KnownPlayer, match_players
from app.mfl.vulture_feed import FeedRow


def row(name, films, league=None):
    return FeedRow(
        display_name=name,
        league_name=league,
        score=0,
        ranking=None,
        films=tuple(sorted(films)),
        is_vulture_staff=False,
        is_podcaster=False,
    )


def player(pid, name, films):
    return KnownPlayer(id=pid, display_name=name, films=tuple(sorted(films)))


def test_exact_match():
    result = match_players([row("Ann", ["a", "b"])], [player(1, "Ann", ["a", "b"])])
    assert list(result.assignments) == [1]
    assert list(result.ambiguous) == []


def test_league_change_keeps_id():
    known = [player(7, "Ann", ["a", "b"])]
    result = match_players([row("Ann", ["a", "b"], league="New League")], known)
    assert list(result.assignments) == [7]


def test_rename_matched_by_unique_film_set():
    result = match_players([row("Annie", ["a", "b"])], [player(1, "Ann", ["a", "b"])])
    assert list(result.assignments) == [1]
    assert list(result.ambiguous) == []


def test_duplicate_film_sets_do_not_match_by_films():
    rows = [row("X", ["a", "b"]), row("Y", ["a", "b"])]
    result = match_players(rows, [player(1, "Ann", ["a", "b"])])
    assert list(result.assignments) == [None, None]
    assert list(result.ambiguous) == [0, 1]


def test_two_rows_cannot_claim_one_player():
    rows = [row("Ann", ["a"]), row("Ann", ["b"])]
    result = match_players(rows, [player(1, "Ann", ["a"])])
    assert list(result.assignments) == [1, None]
    assert list(result.ambiguous) == []


def test_name_match_tolerates_one_retitled_film():
    result = match_players([row("Ann", ["a", "b", "x"])], [player(1, "Ann", ["a", "b", "c"])])
    assert list(result.assignments) == [1]
    assert list(result.ambiguous) == []


def test_same_name_different_roster_is_a_new_player():
    result = match_players([row("Ann", ["z"])], [player(1, "Ann", ["a"])])
    assert list(result.assignments) == [None]
    assert list(result.ambiguous) == []


def test_name_match_rejects_two_changed_titles():
    result = match_players([row("Ann", ["a", "x", "y"])], [player(1, "Ann", ["a", "b", "c"])])
    assert list(result.assignments) == [None]


def test_name_match_rejects_different_roster_sizes():
    result = match_players([row("Ann", ["a", "b"])], [player(1, "Ann", ["a", "b", "c"])])
    assert list(result.assignments) == [None]


def test_name_match_rejects_empty_film_sets():
    result = match_players([row("Ann", [])], [player(1, "Ann", ["a"])])
    assert list(result.assignments) == [None]
    assert list(result.ambiguous) == []


def test_rejected_name_pair_stays_free_for_film_pass():
    result = match_players([row("Annie", ["a", "b"])], [player(1, "Ann", ["a", "b"])])
    assert list(result.assignments) == [1]


def test_unknown_row_is_new_and_not_ambiguous():
    result = match_players([row("Zed", ["q"])], [player(1, "Ann", ["a"])])
    assert list(result.assignments) == [None]
    assert list(result.ambiguous) == []


def test_duplicate_players_make_row_ambiguous():
    known = [player(1, "Ann", ["a"]), player(2, "Bob", ["a"])]
    result = match_players([row("Cy", ["a"])], known)
    assert list(result.assignments) == [None]
    assert list(result.ambiguous) == [0]


def test_empty_film_set_never_matches_by_films():
    result = match_players([row("Annie", [])], [player(1, "Ann", [])])
    assert list(result.assignments) == [None]
    assert list(result.ambiguous) == []


def test_two_rows_cannot_claim_one_name_pass_refusal():
    rows = [row("Ann", ["x"]), row("Ann", ["y"])]
    result = match_players(rows, [player(1, "Ann", ["a"])])
    assert list(result.assignments) == [None, None]
    assert list(result.ambiguous) == [0, 1]


def test_shared_film_set_without_known_player_is_not_ambiguous():
    rows = [row("X", ["a"]), row("Y", ["a"])]
    result = match_players(rows, [player(1, "Ann", ["z"])])
    assert list(result.assignments) == [None, None]
    assert list(result.ambiguous) == []


def test_31k_rows_matched_by_films_are_fast():
    n = 31_000
    rows = [row(f"new{i}", [f"f{i}"]) for i in range(n)]
    known = [player(i, f"old{i}", [f"f{i}"]) for i in range(n)]
    start = time.perf_counter()
    result = match_players(rows, known)
    assert time.perf_counter() - start < 2
    assert list(result.assignments) == list(range(n))


def test_31k_rows_are_fast():
    n = 31_000
    rows = [row(f"n{i}", [f"f{i}", f"g{i % 50}"]) for i in range(n)]
    known = [player(i, f"n{i}", [f"f{i}", f"g{i % 50}"]) for i in range(n)]
    start = time.perf_counter()
    result = match_players(rows, known)
    assert time.perf_counter() - start < 2
    assert list(result.assignments) == list(range(n))
