"""Local diary backfill for Wrapped: `uv run python -m app.pipeline.diary_backfill`.

For each Discord member (or the --user list) it syncs one diary year into
user_diary_entries, then scrapes every film the diary references that has no
Films row, then fills Films.release_year from the diary where it is NULL,
then runs bpdiscord's `yarn enrich:films` for the year so every logged film has
its TMDB details. The bpdiscord checkout is $BPDISCORD_DIR, else ../bpdiscord.

Run it from a residential IP: Letterboxd blocks Railway for diary HTML. A
Letterboxd block stops the run (it is IP-wide); per-member failures are
recorded in user_diary_syncs and the run continues.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import subprocess
import sys
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from letterboxdpy.core.exceptions import ResourceNotFoundError
from supabase import Client

from app.pipeline import letterboxd_throttle
from app.pipeline.film_ratings import scrape_and_upsert_film, tombstone_film
from app.pipeline.missing import get_missing_film_slugs
from app.pipeline.user_diary import SyncResult, record_sync, sync_member_year

log = logging.getLogger("moviemaestro.diary_backfill")

SLUG_BATCH = 200


@dataclass
class BackfillReport:
    members: dict[str, str] = field(default_factory=dict)  # lbusername -> status
    entries: int = 0
    deleted: int = 0
    films_scraped: int = 0
    films_tombstoned: int = 0
    film_failures: list[str] = field(default_factory=list)
    years_filled: int = 0
    blocked: bool = False


def discord_members(supabase: Client) -> list[str]:
    """Users rows with is_discord = true. Non-Discord profiles count nowhere in Wrapped."""
    resp = supabase.table("Users").select("lbusername").eq("is_discord", True).execute()
    return sorted({r["lbusername"] for r in (resp.data or []) if r.get("lbusername")})


async def _scrape_missing_films(supabase: Client, report: BackfillReport) -> None:
    for slug in await asyncio.to_thread(get_missing_film_slugs, supabase):
        try:
            await letterboxd_throttle.call(scrape_and_upsert_film, supabase, slug)
            report.films_scraped += 1
        except ResourceNotFoundError:
            await asyncio.to_thread(tombstone_film, supabase, slug)
            report.films_tombstoned += 1
        except Exception as e:  # noqa: BLE001 — record + continue
            if letterboxd_throttle.is_block_error(e):
                raise
            report.film_failures.append(f"{slug}: {type(e).__name__}: {e}")


def fill_release_years(supabase: Client, release_years: dict[str, int]) -> int:
    """Set Films.release_year from the diary only where it is still NULL."""
    max_year = datetime.now(timezone.utc).year + 5
    plausible = {s: y for s, y in release_years.items() if 1888 <= y <= max_year}
    slugs = sorted(plausible)
    filled = 0
    for i in range(0, len(slugs), SLUG_BATCH):
        resp = (
            supabase.table("Films")
            .select("film_slug")
            .in_("film_slug", slugs[i : i + SLUG_BATCH])
            .is_("release_year", "null")
            .execute()
        )
        for row in resp.data or []:
            slug = row["film_slug"]
            updated = (
                supabase.table("Films")
                .update({"release_year": plausible[slug]})
                .eq("film_slug", slug)
                .is_("release_year", "null")
                .execute()
            )
            filled += 1 if updated.data else 0
    return filled


async def _sync_or_record_failure(
    supabase: Client, lbusername: str, year: int, dry_run: bool
) -> SyncResult:
    """A DB error on one member must not stop the rest; a block still does."""
    try:
        return await sync_member_year(supabase, lbusername, year, dry_run=dry_run)
    except Exception as e:  # noqa: BLE001 — record + continue
        if letterboxd_throttle.is_block_error(e):
            raise
        result = SyncResult(status="failed", error=f"{type(e).__name__}: {e}")
        if not dry_run:
            try:
                await asyncio.to_thread(record_sync, supabase, lbusername, year, result)
            except Exception:  # noqa: BLE001 — the failure is still in the report
                log.exception("could not record the failed sync for %s", lbusername)
        return result


async def run(
    supabase: Client, year: int, *, users: list[str] | None = None, dry_run: bool = False
) -> BackfillReport:
    report = BackfillReport()
    members = users or await asyncio.to_thread(discord_members, supabase)
    release_years: dict[str, int] = {}
    try:
        for i, lbusername in enumerate(members, start=1):
            result = await _sync_or_record_failure(supabase, lbusername, year, dry_run)
            report.members[lbusername] = result.status
            report.entries += result.entry_count
            report.deleted += result.deleted
            release_years.update(result.release_years)
            log.info(
                "[%d/%d] %s: %s, %d entries, %d removed%s",
                i, len(members), lbusername, result.status, result.entry_count,
                result.deleted, f" ({result.error})" if result.error else "",
            )
        if not dry_run:
            await _scrape_missing_films(supabase, report)
            report.years_filled = await asyncio.to_thread(
                fill_release_years, supabase, release_years
            )
    except Exception as e:
        if not letterboxd_throttle.is_block_error(e):
            raise
        report.blocked = True
        log.error("Letterboxd blocked this IP (%s); stopping. Re-run later.", type(e).__name__)
    return report


def bpdiscord_dir() -> Path:
    configured = os.environ.get("BPDISCORD_DIR")
    if configured:
        return Path(configured).expanduser()
    return Path(__file__).resolve().parents[3] / "bpdiscord"


def enrich_films(year: int, checkout: Path) -> bool:
    """Run bpdiscord's TMDB enrichment for the year's diary films. True on success."""
    if not (checkout / "package.json").is_file():
        log.error("Cannot enrich films: no bpdiscord checkout at %s (set BPDISCORD_DIR).", checkout)
        return False
    log.info("\nEnriching %d diary films from TMDB (bpdiscord at %s)", year, checkout)
    try:
        result = subprocess.run(
            ["yarn", "enrich:films", "--year", str(year), "--yes"], cwd=checkout, check=False
        )
    except OSError as e:
        log.error("Cannot enrich films: %s", e)
        return False
    return result.returncode == 0


def _parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--year", type=int, default=datetime.now(timezone.utc).year)
    parser.add_argument("--user", action="append", dest="users", help="repeatable; default: every Discord member")
    parser.add_argument("--dry-run", action="store_true", help="scrape and report, write nothing")
    parser.add_argument(
        "--no-enrich", dest="enrich", action="store_false", help="skip bpdiscord's yarn enrich:films"
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    from app.db import get_supabase

    args = _parse_args(sys.argv[1:] if argv is None else argv)
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    users = [u.strip().lower() for u in args.users] if args.users else None
    report = asyncio.run(run(get_supabase(), args.year, users=users, dry_run=args.dry_run))

    statuses = list(report.members.values())
    log.info(
        "\nMembers: %d complete, %d suspect_empty, %d failed",
        statuses.count("complete"), statuses.count("suspect_empty"), statuses.count("failed"),
    )
    log.info("Entries: %d stored, %d removed", report.entries, report.deleted)
    if not args.dry_run:
        log.info(
            "Films: %d scraped, %d tombstoned, %d failed; %d release years filled",
            report.films_scraped, report.films_tombstoned, len(report.film_failures),
            report.years_filled,
        )
    for failure in report.film_failures:
        log.info("  %s", failure)
    ok = not report.blocked and "failed" not in statuses and not report.film_failures
    if not args.dry_run and args.enrich:
        ok = enrich_films(args.year, bpdiscord_dir()) and ok
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
