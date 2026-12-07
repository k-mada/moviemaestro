"""Tests for the per-film points solve (app/mfl/film_solve.py)."""

from __future__ import annotations

import pytest

from app.mfl.film_solve import SolveRejected, solve_film_points
from app.mfl.vulture_feed import FeedRow


def _row(score: int, *films: str) -> FeedRow:
    return FeedRow(
        display_name=f"p{score}",
        league_name=None,
        score=score,
        ranking=None,
        films=films,
        is_vulture_staff=False,
        is_podcaster=False,
    )


def test_exact_integers():
    assert solve_film_points([_row(10, "A"), _row(15, "A", "B")]) == {"A": 10, "B": 5}


def test_always_coowned_is_none():
    assert solve_film_points([_row(15, "A", "B")]) == {"A": None, "B": None}


def test_coowned_pair_does_not_hide_a_separable_film():
    points = solve_film_points([_row(15, "A", "B"), _row(22, "A", "B", "C")])
    assert points == {"A": None, "B": None, "C": 7}


def test_rows_without_films_ignored():
    assert solve_film_points([_row(0), _row(40), _row(10, "A")]) == {"A": 10}


def test_no_owned_films_is_empty():
    assert solve_film_points([_row(0)]) == {}


def test_inconsistent_rejected():
    with pytest.raises(SolveRejected, match="residual"):
        solve_film_points([_row(10, "A"), _row(12, "A")])
