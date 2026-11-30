"""Shared status types, job model, and episode hooks for the ingest queue.

Kept separate from :mod:`engine.ingest_queue` so the queue implementation stays
readable and under the repository's file-size limit. Nothing here opens a
database or starts a task; it is safe to import from routers, handlers, and the
process-local episode cache.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Awaitable, Callable

logger = logging.getLogger(__name__)

STATUS_PENDING = "pending"
STATUS_RUNNING = "running"
STATUS_DONE = "done"
STATUS_FAILED = "failed"
STATUS_CANCELLED = "cancelled"

TERMINAL_JOB_STATUSES = frozenset({STATUS_DONE, STATUS_FAILED, STATUS_CANCELLED})


class QueueFullError(RuntimeError):
    """Raised when the ingestion backlog exceeds the configured limit."""


class ClaimLost(RuntimeError):
    """Raised when a job no longer owns its claim.

    Every token-fenced write checks its rowcount; zero means another process
    recovered the job (or the claim was replaced). The handler must stop writing
    the graph immediately: continuing would race the new owner and duplicate an
    episode that the drain path cannot see.
    """


class MutationTimeoutError(RuntimeError):
    """Raised when a destructive operation cannot drain running ingest in time.

    The HTTP layer maps this to 409. Failing loudly is required: acknowledging a
    delete that ran while writes were still in flight would be a fake success.
    """


@dataclass(frozen=True)
class EpisodeOutcome:
    """Terminal outcome reported to episode-status hooks.

    ``status`` is one of ``done`` / ``failed`` / ``cancelled``. Callers must not
    infer success from a boolean: a failed episode is terminal but not written.
    """

    status: str
    error: str | None = None


@dataclass(frozen=True)
class EpisodeJobStatus:
    """Durable status of the job that owns a placeholder episode uuid.

    ``status`` is the *per-episode* status: a partially successful job reports
    ``done`` (no error) for written episodes and ``failed`` (with ``error``) for
    the missing ones.
    """

    status: str
    error: str | None
    result_uuid: str | None
    episode: dict[str, Any] | None
    graph_id: str | None
    kind: str | None = None
    batch_id: str | None = None
    item_id: str | None = None


@dataclass
class IngestJob:
    """A claimed job handed to a handler."""

    id: int
    graph_id: str
    kind: str
    payload: dict[str, Any]
    attempts: int
    max_attempts: int
    claim_token: str
    episode_uuids: list[str] = field(default_factory=list)
    completed_episode_uuids: set[str] = field(default_factory=set)
    completed_episode_results: dict[str, str] = field(default_factory=dict)
    cancelled_episode_uuids: set[str] = field(default_factory=set)
    retryable_predicate: Callable[[BaseException], bool] | None = None
    persist_episode_done: (
        Callable[[str, str | None], Awaitable[None]] | None
    ) = None
    claim_checker: Callable[[], Awaitable[None]] | None = None

    async def ensure_claim(self) -> None:
        """Raise :class:`ClaimLost` unless this job still owns its claim.

        Handlers call this immediately before every graph write. A reclaimed job
        must stop instead of racing the new owner with concurrent Cypher.
        """
        if self.claim_checker is not None:
            await self.claim_checker()

    def is_retryable_error(self, exc: BaseException) -> bool:
        """Return whether the queue's policy considers ``exc`` worth retrying."""
        if self.retryable_predicate is None:
            return False
        try:
            return bool(self.retryable_predicate(exc))
        except Exception:
            # A broken predicate must be visible, but it cannot turn a failure
            # into a success: treat it as non-retryable and log the cause.
            logger.exception(
                "retry predicate failed for job %s (%s); treating as permanent",
                self.id,
                self.kind,
            )
            return False

    def will_retry(self, exc: BaseException) -> bool:
        """Whether the queue will retry this attempt after ``exc``."""
        return self.attempts < self.max_attempts and self.is_retryable_error(exc)

    async def mark_episode_done(
        self, episode_uuid: str | None, result_uuid: str | None = None
    ) -> None:
        """Persist one written episode (and its real uuid) so a retry skips it."""
        if not episode_uuid or episode_uuid in self.completed_episode_uuids:
            return
        if self.persist_episode_done is not None:
            await self.persist_episode_done(episode_uuid, result_uuid)
        self.completed_episode_uuids.add(episode_uuid)
        if result_uuid:
            self.completed_episode_results[episode_uuid] = result_uuid


Handler = Callable[[Any, IngestJob], Awaitable[str | None]]
EpisodeHook = Callable[[str, EpisodeOutcome], None]


# ── episode status hooks ──────────────────────────────────────────────────────
# The routers keep an in-process {episode_uuid: processed} cache so clients can
# poll /graph/episodes/{uuid} without a database round-trip. The queue notifies
# it without importing routers. SQLite remains the authoritative source.
_episode_hooks: list[EpisodeHook] = []


def register_episode_hook(hook: EpisodeHook) -> None:
    """Register ``hook(episode_uuid, outcome)`` called on episode completion."""
    if hook not in _episode_hooks:
        _episode_hooks.append(hook)


def notify_episode(episode_uuid: str | None, outcome: EpisodeOutcome) -> None:
    """Notify every registered hook about an episode's terminal status."""
    if not episode_uuid:
        return
    for hook in list(_episode_hooks):
        try:
            hook(episode_uuid, outcome)
        except Exception:  # never let a status hook break ingestion
            logger.exception("episode status hook failed for %s", episode_uuid)


def iso_after(seconds: float) -> str:
    """Return an ISO-8601 UTC timestamp ``seconds`` from now."""
    return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).isoformat()
