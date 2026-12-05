"""Unit tests for the Vulture leaderboard feed parser (app/mfl/vulture_feed.py)."""

from __future__ import annotations

import gzip
import json
import zlib
from datetime import date
from pathlib import Path

import pytest

from app.mfl.vulture_feed import FeedFormatError, parse_feed, parse_hub_updated_on

SAMPLE = (Path(__file__).parent / "fixtures" / "vulture_feed_sample.json").read_bytes()


def _feed(*rows: dict) -> bytes:
    return json.dumps(list(rows)).encode()


def test_quoted_title_with_commas_is_one_film():
    raw = _feed(
        {
            "displayName": "a",
            "score": 1,
            "movies": 'Josephine, "Your Mother, Your Mother, Your Mother", Verity',
        }
    )
    films = parse_feed(raw).rows[0].films
    assert len(films) == 3
    assert "Your Mother, Your Mother, Your Mother" in films


def test_row_without_movies_has_no_films():
    parsed = parse_feed(_feed({"displayName": "a", "score": 0}))
    assert parsed.rows[0].films == ()
    assert parsed.rows[0].ranking is None


def test_row_without_display_name_is_skipped_and_counted():
    parsed = parse_feed(_feed({"score": 0}, {"displayName": "a", "score": 3}))
    assert [r.display_name for r in parsed.rows] == ["a"]
    assert parsed.skipped == 1


def test_league_name_is_stripped_and_empty_becomes_none():
    parsed = parse_feed(
        _feed(
            {"displayName": "a", "score": 1, "leagueName": "  bigpicdiscord "},
            {"displayName": "b", "score": 1, "leagueName": "   "},
            {"displayName": "c", "score": 1},
        )
    )
    assert [r.league_name for r in parsed.rows] == ["bigpicdiscord", None, None]


def test_films_are_sorted_stripped_with_empties_dropped():
    parsed = parse_feed(_feed({"displayName": "a", "score": 1, "movies": " Zed , Alpha,, "}))
    assert parsed.rows[0].films == ("Alpha", "Zed")


def test_gzip_and_plain_bytes_parse_identically_and_share_hash():
    plain = parse_feed(SAMPLE)
    zipped = parse_feed(gzip.compress(SAMPLE))
    assert plain.rows == zipped.rows
    assert plain.content_hash == zipped.content_hash
    assert zipped.decoded == SAMPLE


def test_sample_fixture_shape():
    parsed = parse_feed(SAMPLE)
    assert parsed.skipped == 1
    assert any(r.league_name == "bigpicdiscord" for r in parsed.rows)
    assert all(isinstance(r.score, int) for r in parsed.rows)


def test_non_json_raises_feed_format_error():
    with pytest.raises(FeedFormatError):
        parse_feed(b"<html>blocked</html>")


def test_top_level_not_a_list_raises():
    with pytest.raises(FeedFormatError):
        parse_feed(b'{"rows": []}')


def test_hub_updated_on():
    assert parse_hub_updated_on("Leaderboard\nUpdated December 3, 2026") == date(2026, 12, 3)
    assert parse_hub_updated_on("Updated December 3, 2026 but no heading") is None
    assert parse_hub_updated_on("Leaderboard with no date") is None


def test_corrupt_gzip_raises_feed_format_error():
    with pytest.raises(FeedFormatError):
        parse_feed(b"\x1f\x8b" + b"garbage not a gzip stream")


def test_truncated_gzip_raises_feed_format_error():
    with pytest.raises(FeedFormatError):
        parse_feed(gzip.compress(SAMPLE)[:-20])


def test_oversized_movies_field_skips_only_that_row():
    parsed = parse_feed(
        _feed(
            {"displayName": "big", "score": 1, "movies": "a" * 200_000},
            {"displayName": "ok", "score": 2, "movies": "X, Y"},
        )
    )
    assert [r.display_name for r in parsed.rows] == ["ok"]
    assert parsed.skipped == 1


def test_malformed_rows_are_skipped_and_good_rows_survive():
    parsed = parse_feed(
        _feed(
            {"displayName": "bad score", "score": "abc"},
            "not a dict",
            {"displayName": "odd movies", "score": 1, "movies": 42},
            {"displayName": "good", "score": 5, "movies": "A, B"},
        )
    )
    assert [r.display_name for r in parsed.rows] == ["odd movies", "good"]
    assert parsed.rows[0].films == ()
    assert parsed.skipped == 2


def _score_feed(score: object) -> bytes:
    return _feed({"displayName": "bad", "score": score}, {"displayName": "ok", "score": 5})


@pytest.mark.parametrize("bad", ["missing", None, 12.9, True, "12"])
def test_non_integer_score_skips_row(bad):
    item = {"displayName": "bad"} if bad == "missing" else {"displayName": "bad", "score": bad}
    parsed = parse_feed(_feed(item, {"displayName": "ok", "score": 5}))
    assert [r.display_name for r in parsed.rows] == ["ok"]
    assert parsed.skipped == 1


def test_integral_float_score_is_accepted():
    parsed = parse_feed(_score_feed(12.0).replace(b'"bad"', b'"x"'))
    assert parsed.rows[0].score == 12
    assert isinstance(parsed.rows[0].score, int)


@pytest.mark.parametrize("token", [b"Infinity", b"-Infinity", b"NaN"])
def test_non_finite_score_skips_row_and_keeps_others(token):
    raw = b'[{"displayName": "bad", "score": ' + token + b'}, {"displayName": "ok", "score": 5}]'
    parsed = parse_feed(raw)
    assert [r.display_name for r in parsed.rows] == ["ok"]
    assert parsed.skipped == 1


@pytest.mark.parametrize("bad", [1.5, "3", True, float("inf")])
def test_bad_ranking_skips_row(bad):
    raw = json.dumps([{"displayName": "bad", "score": 1, "ranking": bad}, {"displayName": "ok", "score": 1}]).encode()
    parsed = parse_feed(raw)
    assert [r.display_name for r in parsed.rows] == ["ok"]
    assert parsed.skipped == 1


def test_ranking_null_and_integral_float():
    parsed = parse_feed(
        _feed(
            {"displayName": "a", "score": 1, "ranking": None},
            {"displayName": "b", "score": 1, "ranking": 4.0},
            {"displayName": "c", "score": 1, "ranking": 7},
        )
    )
    assert [r.ranking for r in parsed.rows] == [None, 4, 7]


def test_flags_require_literal_true():
    parsed = parse_feed(
        _feed(
            {"displayName": "a", "score": 1, "isVultureStaff": "false", "isPodcaster": "false"},
            {"displayName": "b", "score": 1, "isVultureStaff": 1, "isPodcaster": True},
            {"displayName": "c", "score": 1, "isVultureStaff": True},
        )
    )
    assert [(r.is_vulture_staff, r.is_podcaster) for r in parsed.rows] == [
        (False, False),
        (False, True),
        (True, False),
    ]


def test_duplicate_titles_in_one_roster_collapse():
    parsed = parse_feed(_feed({"displayName": "a", "score": 1, "movies": "A, B, A"}))
    assert parsed.rows[0].films == ("A", "B")


def test_rows_are_a_tuple_and_decoded_is_not_in_repr():
    parsed = parse_feed(SAMPLE)
    assert isinstance(parsed.rows, tuple)
    assert "decoded" not in repr(parsed)


def test_deflate_corruption_raises_feed_format_error():
    packed = bytearray(gzip.compress(SAMPLE))
    mid = len(packed) // 2
    for i in range(mid, mid + 16):
        packed[i] ^= 0xFF
    with pytest.raises(zlib.error):
        gzip.decompress(bytes(packed))
    with pytest.raises(FeedFormatError):
        parse_feed(bytes(packed))
