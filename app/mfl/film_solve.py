"""Per-film official points from one snapshot: each roster's score is the sum of its
films' points, so the points are the least-squares solution of rosters x films."""

from __future__ import annotations

from collections.abc import Sequence

import numpy as np

from app.mfl.vulture_feed import FeedRow

MAX_RESIDUAL = 0.5
NULL_TOLERANCE = 1e-9


class SolveRejected(Exception):
    pass


def solve_film_points(rows: Sequence[FeedRow]) -> dict[str, int | None]:
    """Vulture title -> official points; None where the title cannot be separated
    from the films it is always owned with. Raises SolveRejected when no assignment
    reproduces every roster's score within MAX_RESIDUAL."""
    owning = [row for row in rows if row.films]
    titles = sorted({title for row in owning for title in row.films})
    if not titles:
        return {}
    column = {title: j for j, title in enumerate(titles)}
    a = np.zeros((len(owning), len(titles)))
    for i, row in enumerate(owning):
        a[i, [column[title] for title in row.films]] = 1.0
    b = np.array([row.score for row in owning], dtype=float)

    # One QR serves both steps: A x = b reduces to R x = Q^T b, and R has A's null space.
    q, r = np.linalg.qr(a)
    x, *_ = np.linalg.lstsq(r, q.T @ b, rcond=None)
    residual = float(np.abs(a @ x - b).max())
    if residual > MAX_RESIDUAL:
        raise SolveRejected(f"max residual {residual:.2f} exceeds {MAX_RESIDUAL}")

    # A film is determined only if no null-space direction moves its value.
    _, s, vt = np.linalg.svd(r, full_matrices=True)
    rank = int((s > s.max() * max(a.shape) * np.finfo(float).eps).sum())
    null = vt[rank:]
    determined = np.linalg.norm(null, axis=0) < NULL_TOLERANCE
    return {
        title: int(round(x[j])) if determined[j] else None for j, title in enumerate(titles)
    }
