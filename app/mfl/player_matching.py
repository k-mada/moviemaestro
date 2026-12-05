"""Assigns Vulture feed rows to stable player ids. Pure: no network or DB."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Hashable, Sequence
from dataclasses import dataclass
from typing import NamedTuple

from app.mfl.vulture_feed import FeedRow


@dataclass(frozen=True)
class KnownPlayer:
    id: int
    display_name: str
    films: tuple[str, ...]


@dataclass(frozen=True)
class MatchResult:
    assignments: tuple[int | None, ...]
    ambiguous: tuple[int, ...]


class _Pass(NamedTuple):
    row_key: Callable[[FeedRow], Hashable | None]
    player_key: Callable[[KnownPlayer], Hashable | None]
    track_ambiguity: bool
    compatible: Callable[[FeedRow, KnownPlayer], bool]


def _any_pair(row: FeedRow, player: KnownPlayer) -> bool:
    return True


def _same_roster_allowing_one_retitle(row: FeedRow, player: KnownPlayer) -> bool:
    if not row.films or len(row.films) != len(player.films):
        return False
    return len(set(row.films) & set(player.films)) >= max(len(row.films) - 1, 1)


_PASSES = (
    _Pass(lambda r: (r.display_name, r.films), lambda p: (p.display_name, p.films), False, _any_pair),
    _Pass(lambda r: r.display_name, lambda p: p.display_name, True, _same_roster_allowing_one_retitle),
    _Pass(lambda r: r.films or None, lambda p: p.films or None, True, _any_pair),
)


def match_players(rows: Sequence[FeedRow], known: Sequence[KnownPlayer]) -> MatchResult:
    """Match one-to-one in three passes: (name, films), name, films.

    Each pass only matches keys held by exactly one unassigned row and one unassigned
    player. Rosters never change, so the name pass also requires both film sets to be
    non-empty, equal in size and to differ by at most one title (Vulture retitling a
    film) while sharing at least one. A unique name pair failing that is a different
    entry, neither matched nor ambiguous, and stays free for the films pass. Empty film sets never match by films.
    A row left new is ambiguous if a name or film-set pass saw its key shared.
    """
    assignments: list[int | None] = [None] * len(rows)
    free_rows = list(range(len(rows)))
    free_players = list(known)
    ambiguous: set[int] = set()

    for spec in _PASSES:
        rows_by_key: dict[Hashable, list[int]] = defaultdict(list)
        for i in free_rows:
            key = spec.row_key(rows[i])
            if key is not None:
                rows_by_key[key].append(i)
        players_by_key: dict[Hashable, list[KnownPlayer]] = defaultdict(list)
        for p in free_players:
            key = spec.player_key(p)
            if key is not None:
                players_by_key[key].append(p)

        taken: set[int] = set()
        for key, key_rows in rows_by_key.items():
            key_players = players_by_key.get(key)
            if not key_players:
                continue
            if len(key_rows) == 1 and len(key_players) == 1:
                if spec.compatible(rows[key_rows[0]], key_players[0]):
                    assignments[key_rows[0]] = key_players[0].id
                    taken.add(key_players[0].id)
            elif spec.track_ambiguity:
                ambiguous.update(key_rows)

        free_rows = [i for i in free_rows if assignments[i] is None]
        free_players = [p for p in free_players if p.id not in taken]

    return MatchResult(tuple(assignments), tuple(sorted(i for i in ambiguous if assignments[i] is None)))
