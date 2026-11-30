"""Ingestion queue handlers — the only place graph writes are executed.

Every handler receives graphiti and a claimed
:class:`~engine.ingest_queue.IngestJob`, performs exactly one bounded unit of
graph work, and returns the real episode uuid when one was created.

Job kinds
---------
``episodes``
    ``mode="single"``: one episode per item through ``add_single_episode``
    (ontology aware). ``mode="bulk"``: the whole item list through
    ``add_episode_bulk`` with the resilient retry/split/single fallback.
``session_memory``
    Zep ``POST /sessions/{id}/memory`` — each message becomes one episode.
``batch_item``
    One item of a Zep Cloud batch, so items of different graphs can run in
    parallel while items of the same graph stay serialised.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, cast

from graphiti_core.utils.bulk_utils import RawEpisode

from engine import zep_batches
from config import settings
from engine.bulk_ingest import (
    BulkIngestRequest,
    add_episode_bulk_resilient,
    ontology_kwargs,
)
from engine.data_ingestion import normalize_episode_body, normalize_episode_type, parse_datetime
from engine.graphiti_engine import add_message_to_graph, add_single_episode
from engine.ingest_payloads import BatchItemPayload, EpisodesPayload, SessionMemoryPayload
from engine.ingest_queue import (
    STATUS_DONE,
    ClaimLost,
    EpisodeOutcome,
    IngestJob,
    notify_episode,
)
from engine.zep_batches import (
    ITEM_SUCCEEDED,
    TERMINAL_ITEM_STATUSES,
)
from models.graph import GraphAddBatchRequest
from ontology_registry import get_ontology

logger = logging.getLogger(__name__)

KIND_EPISODES = "episodes"
KIND_SESSION_MEMORY = "session_memory"
KIND_BATCH_ITEM = "batch_item"


@dataclass(frozen=True)
class EpisodeWriteContext:
    """Inputs shared by the single and bulk episode writers."""

    graphiti: Any
    job: IngestJob
    graph_id: str
    ontology: Any


def _pending_episodes(
    job: IngestJob, episodes: list[dict[str, Any]]
) -> list[tuple[int, dict[str, Any]]]:
    """Return episodes that are neither written nor cancelled yet."""
    completed = job.completed_episode_uuids
    cancelled = job.cancelled_episode_uuids
    return [
        (index, item)
        for index, item in enumerate(episodes)
        if item.get("uuid") not in completed and item.get("uuid") not in cancelled
    ]


def _to_raw_episode(graph_id: str, index: int, item: dict[str, Any]) -> RawEpisode:
    """Convert one queued episode payload into graphiti's ``RawEpisode``."""
    return RawEpisode(
        name=item.get("name") or f"ep_{graph_id}_{index}",
        content=normalize_episode_body(item.get("content") or "", item.get("source")),
        source_description=item.get("source_description") or "",
        source=normalize_episode_type(item.get("source")),
        reference_time=parse_datetime(item.get("reference_time")) or datetime.now(timezone.utc),
    )


async def _run_bulk(
    context: EpisodeWriteContext, episodes: list[tuple[int, dict[str, Any]]]
) -> None:
    """Write the pending episodes through the resilient bulk path."""
    raw_episodes = [
        _to_raw_episode(context.graph_id, index, item) for index, item in episodes
    ]
    uuid_by_episode = {
        id(raw): item.get("uuid") for raw, (_index, item) in zip(raw_episodes, episodes)
    }

    async def report(raw_episode: RawEpisode, real_uuid: str | None) -> None:
        episode_uuid = uuid_by_episode.get(id(raw_episode))
        await context.job.mark_episode_done(episode_uuid, real_uuid)
        notify_episode(episode_uuid, EpisodeOutcome(STATUS_DONE))

    body = GraphAddBatchRequest(
        graph_id=context.graph_id,
        user_id=context.job.payload.get("user_id"),
        episodes=[],
    )
    request = BulkIngestRequest(
        graphiti=context.graphiti,
        body=body,
        ontology=context.ontology,
        ensure_claim=context.job.ensure_claim,
    )
    chunk_size = settings.graph_bulk_chunk_size
    for start in range(0, len(raw_episodes), chunk_size):
        await add_episode_bulk_resilient(
            request, raw_episodes[start:start + chunk_size], on_episode_done=report
        )


async def _run_single(
    context: EpisodeWriteContext, episodes: list[tuple[int, dict[str, Any]]]
) -> str | None:
    """Write the pending episodes one at a time and return the last uuid."""
    result_uuid: str | None = None
    for _index, item in episodes:
        # Verify ownership before every graph write: a reclaimed job must not
        # keep writing episodes the new owner and the drain path cannot see.
        await context.job.ensure_claim()
        result_uuid, _name = await add_single_episode(
            context.graphiti,
            graph_id=context.graph_id,
            data=item.get("content") or "",
            ep_type=item.get("source") or "text",
            source_description=item.get("source_description") or "user",
            created_at=parse_datetime(item.get("reference_time")),
            **ontology_kwargs(context.ontology),
        )
        # Mark this specific episode done as soon as its write succeeded; a
        # retry must skip it instead of replaying the whole batch.
        await context.job.mark_episode_done(item.get("uuid"), result_uuid)
        notify_episode(item.get("uuid"), EpisodeOutcome(STATUS_DONE))
    return result_uuid


async def run_episodes(graphiti: Any, job: IngestJob) -> str | None:
    """Ingest the not-yet-written episodes and return the last real uuid.

    Episodes recorded as done or cancelled by an earlier attempt are skipped, so
    retrying a partially successful batch only replays the missing writes.
    """
    payload = cast(EpisodesPayload, job.payload)
    graph_id = payload.get("graph_id") or job.graph_id
    episodes = payload.get("episodes") or []
    pending = _pending_episodes(job, episodes)
    if not pending:
        return None
    ontology = get_ontology(graph_id=graph_id, user_id=payload.get("user_id"))
    context = EpisodeWriteContext(
        graphiti=graphiti, job=job, graph_id=graph_id, ontology=ontology
    )
    if payload.get("mode") == "bulk":
        await _run_bulk(context, pending)
        return None
    return await _run_single(context, pending)


async def run_session_memory(graphiti: Any, job: IngestJob) -> str | None:
    """Ingest all not-yet-written messages of a ``/sessions/{id}/memory`` request.

    Each message carries a stable episode uuid, so a job retried after a partial
    failure skips the messages that already landed instead of duplicating them.
    """
    payload = cast(SessionMemoryPayload, job.payload)
    session_id = payload.get("session_id") or job.graph_id
    messages = payload.get("messages") or []
    episode_uuids = payload.get("episode_uuids") or []
    if not messages:
        return None
    if len(episode_uuids) != len(messages):
        # Without one stable id per message a retry cannot be idempotent. Fail
        # loudly instead of silently duplicating writes.
        raise ValueError(
            "session_memory payload must carry one episode_uuid per message"
        )
    completed = job.completed_episode_uuids
    cancelled = job.cancelled_episode_uuids
    for index, message in enumerate(messages):
        episode_uuid = episode_uuids[index]
        if episode_uuid in completed or episode_uuid in cancelled:
            # A message cancelled before the job started must not be written,
            # even though the job itself still has other messages to ingest.
            continue
        await job.ensure_claim()
        await add_message_to_graph(graphiti, session_id, message)
        await job.mark_episode_done(episode_uuid)
    return None


async def run_batch_item(graphiti: Any, job: IngestJob) -> str | None:
    """Ingest one Zep batch item and keep its durable state in sync.

    Item status lives in SQLite, so a job claimed by another process (or after a
    restart) sees the same state. An item already ``succeeded`` returns its real
    episode uuid instead of writing it twice.
    """
    payload = cast(BatchItemPayload, job.payload)
    batch_id = payload.get("batch_id") or ""
    item_id = payload.get("item_id") or ""
    graph_id = payload.get("graph_id") or job.graph_id
    await job.ensure_claim()
    detail = await zep_batches.get_item(batch_id, item_id)
    if detail is None:
        raise LookupError(
            f"batch item {item_id!r} of batch {batch_id!r} is not in the batch store"
        )
    placeholder_uuid = detail["episode_uuid"]
    if detail["status"] in TERMINAL_ITEM_STATUSES:
        # The item was already completed or cancelled by another owner; writing
        # again would duplicate an episode the batch state says is terminal.
        return detail["result_uuid"] if detail["status"] == ITEM_SUCCEEDED else None
    try:
        if placeholder_uuid in job.cancelled_episode_uuids:
            await zep_batches.mark_item_cancelled(batch_id, item_id)
            return None
        existing_uuid = await _reuse_existing_result(
            job, batch_id=batch_id, item_id=item_id, detail=detail
        )
        if existing_uuid is not None:
            return existing_uuid
        episode_uuid = await _write_batch_episode(graphiti, job, graph_id=graph_id)
        # Record graph progress first: if the process dies before the batch row
        # is updated, the retry finds the placeholder in ingest_job_episodes and
        # only fixes the batch state instead of writing the episode again.
        await job.mark_episode_done(placeholder_uuid, episode_uuid)
        await zep_batches.mark_item_succeeded(batch_id, item_id, episode_uuid)
    except Exception as exc:
        # The whole write-plus-state path is covered: a post-processing failure
        # (for example SQLite busy) must not leave the item ``processing`` and
        # the batch unfinalised forever.
        await _record_item_failure(
            job, batch_id=batch_id, item_id=item_id, exc=exc
        )
        raise
    return episode_uuid


async def _write_batch_episode(graphiti: Any, job: IngestJob, *, graph_id: str) -> str:
    """Write the batch episode while the worker still owns the job."""
    await job.ensure_claim()
    payload = cast(BatchItemPayload, job.payload)
    ontology = get_ontology(graph_id=graph_id, user_id=payload.get("user_id"))
    episode_uuid, _name = await add_single_episode(
        graphiti,
        graph_id=graph_id,
        data=payload.get("data") or "",
        ep_type=payload.get("data_type") or "text",
        source_description=payload.get("source_description") or "batch",
        created_at=parse_datetime(payload.get("created_at")),
        **ontology_kwargs(ontology),
    )
    return episode_uuid


async def _reuse_existing_result(
    job: IngestJob,
    *,
    batch_id: str,
    item_id: str,
    detail: zep_batches.BatchItemDetail,
) -> str | None:
    """Return the real uuid when the item was already written."""
    placeholder_uuid = detail["episode_uuid"]
    if placeholder_uuid not in job.completed_episode_uuids:
        return None
    # The graph write landed in an earlier attempt; only the batch state update
    # was missing.
    real_uuid = job.completed_episode_results.get(placeholder_uuid)
    if real_uuid:
        await zep_batches.mark_item_succeeded(batch_id, item_id, real_uuid)
        return real_uuid
    return None


async def _record_item_failure(
    job: IngestJob, *, batch_id: str, item_id: str, exc: Exception
) -> None:
    """Mark a permanently failed item, never overriding a succeeded one."""
    if isinstance(exc, ClaimLost) or job.will_retry(exc):
        # The job will retry, or another process owns it; item state is theirs.
        return
    message = str(exc) or type(exc).__name__
    try:
        await zep_batches.mark_item_failed(batch_id, item_id, message)
    except Exception:
        # Never hide the original failure behind a state-update failure: the
        # queue still fails (and retries) the job, and the log names the item.
        logger.exception("could not record failure for batch item %s", item_id)


HANDLERS = {
    KIND_EPISODES: run_episodes,
    KIND_SESSION_MEMORY: run_session_memory,
    KIND_BATCH_ITEM: run_batch_item,
}
