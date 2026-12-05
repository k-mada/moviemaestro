"""Assigns Vulture feed rows to stable player ids. Pure: no network or DB."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Hashable, Sequence
from dataclasses import dataclass

from app.mfl.vulture_feed import FeedRow


@dataclass(frozen=True)
class KnownPlayer:
    id: int
    display_name: str
    films: tuple[str, ...]


@dataclass(frozen=True)
class MatchResult:
    assignments: list[int | None]
    ambiguous: list[int]


def match_players(rows: Sequence[FeedRow], known: Sequence[KnownPlayer]) -> MatchResult:
    """Match one-to-one in three passes: (name, films), name, films.

    Each pass only matches keys held by exactly one unassigned row and one unassigned
    player. Empty film sets never match by films. A row left new is ambiguous if a
    name or film-set pass saw its key shared.
    """
    assignments: list[int | None] = [None] * len(rows)
    free_rows = list(range(len(rows)))
    free_players = list(known)
    ambiguous: set[int] = set()

    passes: list[tuple[Callable[[FeedRow], Hashable | None], Callable[[KnownPlayer], Hashable | None], bool]] = [
        (lambda r: (r.display_name, r.films), lambda p: (p.display_name, p.films), False),
        (lambda r: r.display_name, lambda p: p.display_name, True),
        (lambda r: r.films or None, lambda p: p.films or None, True),
    ]
    for row_key, player_key, track in passes:
        rows_by_key: dict[Hashable, list[int]] = defaultdict(list)
        for i in free_rows:
            key = row_key(rows[i])
            if key is not None:
                rows_by_key[key].append(i)
        players_by_key: dict[Hashable, list[KnownPlayer]] = defaultdict(list)
        for p in free_players:
            key = player_key(p)
            if key is not None:
                players_by_key[key].append(p)

        taken: set[int] = set()
        for key, key_rows in rows_by_key.items():
            key_players = players_by_key.get(key)
            if not key_players:
                continue
            if len(key_rows) == 1 and len(key_players) == 1:
                assignments[key_rows[0]] = key_players[0].id
                taken.add(key_players[0].id)
            elif track:
                ambiguous.update(key_rows)

        free_rows = [i for i in free_rows if assignments[i] is None]
        free_players = [p for p in free_players if p.id not in taken]

    return MatchResult(assignments, sorted(i for i in ambiguous if assignments[i] is None))
