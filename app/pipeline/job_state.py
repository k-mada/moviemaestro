"""State manager for a single refresh_jobs row.

Wraps all reads and writes a pipeline run makes against the row: progress
updates (throttled), cancel polling, log_tail FIFO, error append, and
terminal status transitions.
"""

from __future__ import annotations

import asyncio
import functools
import logging
import threading
import time
from collections import deque
from collections.abc import Callable, Iterable
from datetime import datetime, timezone
from typing import Any, TypeVar
from uuid import UUID

from supabase import Client

log = logging.getLogger("moviemaestro.job_state")

T = TypeVar("T")

LOG_TAIL_LINES = 50
PROGRESS_FLUSH_EVERY_ITEMS = 5
PROGRESS_FLUSH_EVERY_SECONDS = 3.0
WORKER_SHUTDOWN_MESSAGE = "worker shut down mid-job"


def _utcnow_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _locked(method: Callable[..., T]) -> Callable[..., T]:
    # On shutdown a cancelled to_thread step can still be using this JobState
    # while fail_on_shutdown writes from another thread.
    @functools.wraps(method)
    def wrapper(self: "JobState", *args: Any, **kwargs: Any) -> T:
        with self._lock:
            return method(self, *args, **kwargs)

    return wrapper


class JobCancelled(Exception):
    """Raised when the orchestrator detects the job was cancelled."""


class JobBlocked(Exception):
    """Raised when a Letterboxd request is blocked (Cloudflare IP flag / 429)
    and retries are exhausted. Aborts the run; the orchestrator records it as a
    terminal failure tagged reason='letterboxd_blocked'."""

    def __init__(self, phase: str, error: Exception) -> None:
        self.phase = phase
        self.error = error
        super().__init__(f"blocked in {phase}: {type(error).__name__}: {error}")


class JobState:
    def __init__(self, supabase: Client, job_id: UUID, *, table: str) -> None:
        self.supabase = supabase
        self.job_id = str(job_id)
        # The refresh_jobs table holds bulk-refresh rows; user_scrape_jobs
        # holds per-user rows. Every read/write goes against `self.table`.
        self.table = table
        self._progress: dict[str, dict[str, Any]] = {}
        self._errors: list[dict[str, Any]] = []
        self._log: deque[str] = deque(maxlen=LOG_TAIL_LINES)
        self._last_flush_at = 0.0
        self._items_since_flush = 0
        self._lock = threading.RLock()

    # --- reads ----------------------------------------------------------------

    def should_stop(self) -> bool:
        """One-shot poll: should this worker stop? True once the row is no longer
        'running' — cancelled by an admin, or failed by bpdiscord as stale."""
        resp = (
            self.supabase.table(self.table)
            .select("status")
            .eq("id", self.job_id)
            .maybe_single()
            .execute()
        )
        if resp is None or not getattr(resp, "data", None):
            # Row vanished — treat as cancelled so we exit cleanly.
            return True
        return resp.data["status"] != "running"

    def another_job_running(self) -> bool:
        """Defense-in-depth single-flight check: is another job 'running'?

        Only meaningful for tables with a global single-flight invariant
        (refresh_jobs). Per-user tables (user_scrape_jobs) scope uniqueness
        per username at SQL, so callers in that path should skip this check.
        """
        resp = (
            self.supabase.table(self.table)
            .select("id")
            .eq("status", "running")
            .neq("id", self.job_id)
            .limit(1)
            .execute()
        )
        return bool(resp.data)

    # --- progress / phase -----------------------------------------------------

    @_locked
    def set_phase(self, phase: str, **initial_progress: Any) -> None:
        """Move to a new phase. Forces an immediate flush."""
        if phase not in self._progress:
            self._progress[phase] = {}
        self._progress[phase].update(initial_progress)
        self._write({"phase": phase, "progress": self._progress})
        self.append_log(f"phase → {phase}")
        self._items_since_flush = 0
        self._last_flush_at = time.monotonic()

    @_locked
    def update_progress(self, phase: str, *, flush: bool = False, **fields: Any) -> None:
        """Throttled progress update — flushes on cadence, or now with `flush`."""
        if phase not in self._progress:
            self._progress[phase] = {}
        self._progress[phase].update(fields)
        self._items_since_flush += 1
        now = time.monotonic()
        if (
            flush
            or self._items_since_flush >= PROGRESS_FLUSH_EVERY_ITEMS
            or now - self._last_flush_at >= PROGRESS_FLUSH_EVERY_SECONDS
        ):
            self._flush_progress(now)

    @_locked
    def flush_progress(self) -> None:
        """Force a flush — call at phase boundaries and terminal transitions."""
        self._flush_progress(time.monotonic())

    def _flush_progress(self, now: float) -> None:
        self._write({"progress": self._progress})
        self._items_since_flush = 0
        self._last_flush_at = now

    # --- errors / log ---------------------------------------------------------

    @_locked
    def add_error(self, phase: str, item: str, error: str | Exception) -> None:
        entry = {
            "phase": phase,
            "item": item,
            "error": f"{type(error).__name__}: {error}" if isinstance(error, Exception) else str(error),
            "at": _utcnow_iso(),
        }
        self._errors.append(entry)
        self.append_log(f"ERROR {phase}/{item}: {entry['error']}")
        self._write({"errors": self._errors})

    @_locked
    def append_log(self, line: str) -> None:
        ts = datetime.now(timezone.utc).strftime("%H:%M:%S")
        self._log.append(f"[{ts}] {line}")

    # --- terminal transitions -------------------------------------------------

    @_locked
    def complete(self) -> None:
        landed = self._write(
            {
                "status": "completed",
                "phase": None,
                "finished_at": _utcnow_iso(),
                "progress": self._progress,
                "errors": self._errors,
            }
        )
        if landed:
            log.info("job %s completed (errors=%d)", self.job_id, len(self._errors))
        else:
            log.info(
                "job %s: complete() was a no-op — row is no longer 'running' "
                "(cancellation raced ahead of the terminal write)",
                self.job_id,
            )

    @_locked
    def fail(self, message: str) -> None:
        self.append_log(f"FAILED: {message}")
        landed = self._write(
            {
                "status": "failed",
                "phase": None,
                "finished_at": _utcnow_iso(),
                "progress": self._progress,
                "errors": self._errors + [{"phase": "orchestrator", "item": None, "error": message, "at": _utcnow_iso()}],
            }
        )
        if landed:
            log.error("job %s failed: %s", self.job_id, message)
        else:
            log.info(
                "job %s: fail() was a no-op — row is no longer 'running' (cancellation raced ahead)",
                self.job_id,
            )

    @_locked
    def fail_blocked(self, phase: str, error: Exception) -> None:
        """Terminal transition for a Letterboxd block. Same write as fail(),
        but the appended error carries reason='letterboxd_blocked' so clients
        can distinguish a transient, retry-worthy block from a generic failure.
        Guarded on status='running' so a racing cancel still wins."""
        msg = f"{type(error).__name__}: {error}"
        self.append_log(f"BLOCKED ({phase}): {msg}")
        landed = self._write(
            {
                "status": "failed",
                "phase": None,
                "finished_at": _utcnow_iso(),
                "progress": self._progress,
                "errors": self._errors
                + [
                    {
                        "phase": phase,
                        "item": None,
                        "error": msg,
                        "reason": "letterboxd_blocked",
                        "at": _utcnow_iso(),
                    }
                ],
            }
        )
        if landed:
            log.warning("job %s blocked by Letterboxd during %s phase", self.job_id, phase)
        else:
            log.info(
                "job %s: fail_blocked() was a no-op — row no longer 'running' (cancellation raced)",
                self.job_id,
            )

    @_locked
    def mark_cancelled(self) -> None:
        """Stop after the row left 'running'. Stamp finished_at only on an admin
        cancel; a row bpdiscord failed as stale keeps its own terminal fields."""
        self.append_log("cancelled — stopping work")
        landed = self._write(
            {
                "phase": None,
                "finished_at": _utcnow_iso(),
                "progress": self._progress,
                "errors": self._errors,
            },
            only_if_status="cancelled",
        )
        if landed:
            log.info("job %s cancelled", self.job_id)
        else:
            log.info("job %s: row no longer running and not cancelled — stopping", self.job_id)

    async def fail_on_shutdown(self) -> None:
        """Best-effort terminal write when the worker process shuts down mid-job.
        Off the event loop so the shutdown timeout holds; never raises."""
        try:
            await asyncio.to_thread(self.fail, WORKER_SHUTDOWN_MESSAGE)
        except Exception:  # noqa: BLE001
            log.exception("job %s: could not record worker shutdown", self.job_id)

    # --- raw write ------------------------------------------------------------

    @_locked
    def _write(self, fields: dict[str, Any], *, only_if_status: str = "running") -> bool:
        # Every write is guarded on status so a late worker cannot overwrite a row
        # that was cancelled or failed under it. Returns whether the row was updated.
        payload = {**fields, "log_tail": "\n".join(self._log), "updated_at": _utcnow_iso()}
        resp = (
            self.supabase.table(self.table)
            .update(payload)
            .eq("id", self.job_id)
            .eq("status", only_if_status)
            .execute()
        )
        return bool(getattr(resp, "data", None))
