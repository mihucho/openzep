"""Resilient bulk/single episode writes.

Lives outside ``routers.graph`` so the ingestion queue workers
(``engine.ingest_tasks``) can reuse the retry / split / single-fallback logic
without importing the HTTP layer.

Progress and delivery semantics
-------------------------------
Every chunk that demonstrably completed is reported through
``on_episode_done`` immediately (bulk result, split half, single fallback), so a
retry skips it. A bulk call that *times out* is different: it may have
committed some episodes before the timeout without telling us which, so the
retry path can rewrite them. That window is at-least-once, not
exactly-once; callers must keep episode writes repeatable.
"""

from __future__ import annotations

import asyncio
import logging
import re
from dataclasses import dataclass
from typing import Any, Awaitable, Callable

import openai
from graphiti_core.llm_client.errors import RateLimitError
from graphiti_core.utils.bulk_utils import RawEpisode

from config import settings
from models.graph import GraphAddBatchRequest

try:
    from neo4j.exceptions import Neo4jError, ServiceUnavailable, SessionExpired, TransientError
except ImportError:
    Neo4jError = None
    NEO4J_RETRYABLE_ERRORS = ()
else:
    NEO4J_RETRYABLE_ERRORS = (ServiceUnavailable, SessionExpired, TransientError)

logger = logging.getLogger(__name__)

# Issue #4: timeouts/retries are configurable so slow upstream LLMs don't drop episodes.
MAX_BULK_SPLIT_DEPTH = 1
MAX_BULK_RETRIES = max(1, settings.graph_max_bulk_retries)
MAX_SINGLE_RETRIES = max(1, settings.graph_max_single_retries)
BULK_TIMEOUT_SECONDS = settings.graph_bulk_timeout_seconds
SINGLE_TIMEOUT_SECONDS = settings.graph_single_timeout_seconds
RETRY_DELAY_SECONDS = 2.0
NEO4J_RETRYABLE_CODE_PREFIXES = (
    "Neo.TransientError",
    "Neo.ClientError.Cluster.NotALeader",
    "Neo.ClientError.General.LeaderChange",
)
HTTP_429_PATTERN = re.compile(r"\b(?:http(?:/\d+(?:\.\d+)?)?|status(?: code)?|error code)[:=]?\s*429\b")


ClaimCheck = Callable[[], Awaitable[None]]


@dataclass(frozen=True)
class BulkIngestRequest:
    """Inputs shared by every retry/split/fallback of one bulk write.

    ``ensure_claim`` is called before each attempted write (bulk, split half, or
    single fallback). It raises when the queue job no longer owns its lease, so
    a reclaimed job stops instead of racing the new owner.
    """

    graphiti: Any
    body: GraphAddBatchRequest
    ontology: Any
    ensure_claim: ClaimCheck | None = None


# ``real_uuid`` is the uuid graphiti assigned to the written episode (``None``
# only when the driver returned an unexpected result shape). Callers persist the
# placeholder -> real mapping so delete/cancel can locate the real episode.
EpisodeDoneCallback = Callable[[RawEpisode, str | None], Awaitable[None]]


async def _check_claim(request: BulkIngestRequest) -> None:
    """Fail before a write when the calling job lost its claim."""
    if request.ensure_claim is not None:
        await request.ensure_claim()


def ontology_kwargs(ontology: Any) -> dict[str, Any]:
    """Return graphiti's ontology keyword arguments for a compiled ontology."""
    if not ontology:
        return {}
    return {
        "entity_types": ontology.entity_types,
        "edge_types": ontology.edge_types,
        "edge_type_map": ontology.edge_type_map,
    }


def build_bulk_kwargs(body: GraphAddBatchRequest, ontology) -> dict[str, Any]:
    """Build graphiti keyword arguments for the ontology attached to a graph."""
    return {"group_id": body.graph_id, **ontology_kwargs(ontology)}


def is_retryable_ingest_error(exc: Exception) -> bool:
    """Return whether an ingestion error can succeed after a retry."""
    if isinstance(
        exc,
        (RateLimitError, openai.RateLimitError, openai.APITimeoutError, openai.APIConnectionError),
    ):
        return True
    if isinstance(exc, asyncio.TimeoutError | TimeoutError):
        return True

    # This classification controls retry versus splitting. Send transient Neo4j
    # failures to queue backoff after retries so overload does not fan out into single writes.
    if isinstance(exc, NEO4J_RETRYABLE_ERRORS):
        return True
    if Neo4jError is not None and isinstance(exc, Neo4jError):
        if (exc.code or "").startswith(NEO4J_RETRYABLE_CODE_PREFIXES):
            return True

    response = getattr(exc, "response", None)
    if getattr(response, "status_code", None) == 429 or getattr(exc, "status_code", None) == 429:
        return True

    message = str(exc).lower()
    return (
        "rate limit" in message
        or "too many requests" in message
        or HTTP_429_PATTERN.search(message) is not None
    )


def _episode_uuid(result: Any) -> str | None:
    """Read the real episode uuid out of graphiti's single-episode result."""
    episode = getattr(result, "episode", None)
    uuid = getattr(episode, "uuid", None)
    return str(uuid) if uuid else None


async def _add_raw_episode(
    request: BulkIngestRequest, raw_episode: RawEpisode
) -> str | None:
    """Write one episode through graphiti's single-episode path."""
    result = await request.graphiti.add_episode(
        name=raw_episode.name,
        episode_body=raw_episode.content,
        source_description=raw_episode.source_description or "",
        reference_time=raw_episode.reference_time,
        source=raw_episode.source,
        **build_bulk_kwargs(request.body, request.ontology),
    )
    return _episode_uuid(result)


def _bulk_result_uuids(
    raw_episodes: list[RawEpisode], result: Any
) -> dict[int, str]:
    """Map ``id(raw_episode)`` to the uuid graphiti created for it.

    ``add_episode_bulk`` returns its ``EpisodicNode`` list in input order; an
    unexpected/None result (or a fake in tests) simply yields no mapping.
    """
    episodes = getattr(result, "episodes", None)
    # A count mismatch makes the positional mapping uncertain, so record none.
    if not isinstance(episodes, (list, tuple)) or len(episodes) != len(raw_episodes):
        return {}
    mapping: dict[int, str] = {}
    for raw_episode, episode in zip(raw_episodes, episodes):
        uuid = getattr(episode, "uuid", None)
        if uuid:
            mapping[id(raw_episode)] = str(uuid)
    return mapping


async def _try_bulk(
    request: BulkIngestRequest, raw_episodes: list[RawEpisode]
) -> tuple[Exception | None, dict[int, str]]:
    """Run one bulk attempt, returning its exception and per-episode uuids.

    A timeout or failure returns no uuid mapping because the call may have
    committed an unknown subset. The caller therefore retries/splits those
    episodes (at-least-once); progress for chunks that did complete elsewhere is
    still reported by ``on_episode_done``.
    """
    # Outside the try: a lost claim must abort the whole job, not be treated as
    # a retryable upstream failure and replayed as singles.
    await _check_claim(request)
    try:
        result = await asyncio.wait_for(
            request.graphiti.add_episode_bulk(
                raw_episodes, **build_bulk_kwargs(request.body, request.ontology)
            ),
            timeout=BULK_TIMEOUT_SECONDS,
        )
        return None, _bulk_result_uuids(raw_episodes, result)
    except Exception as exc:
        return exc, {}


async def _try_single(
    request: BulkIngestRequest, raw_episode: RawEpisode
) -> tuple[Exception | None, str | None]:
    """Run one single-episode attempt, returning its exception and real uuid."""
    # Outside the try for the same reason as ``_try_bulk``.
    await _check_claim(request)
    try:
        uuid = await asyncio.wait_for(
            _add_raw_episode(request, raw_episode), timeout=SINGLE_TIMEOUT_SECONDS
        )
        return None, uuid
    except Exception as exc:
        return exc, None


async def _report_done(
    on_episode_done: EpisodeDoneCallback | None,
    raw_episodes: list[RawEpisode],
    uuids: dict[int, str],
) -> None:
    """Report successfully written episodes so a retry can skip them."""
    if on_episode_done is None:
        return
    for raw_episode in raw_episodes:
        await on_episode_done(raw_episode, uuids.get(id(raw_episode)))


async def _add_single_resilient(
    request: BulkIngestRequest,
    raw_episode: RawEpisode,
    *,
    on_episode_done: EpisodeDoneCallback | None = None,
) -> None:
    """Retry a single-episode write and raise once every attempt has failed."""
    for attempt in range(1, MAX_SINGLE_RETRIES + 1):
        exc, uuid = await _try_single(request, raw_episode)
        if exc is None:
            logger.info(
                "add_episode single fallback done: %s (%s)",
                request.body.graph_id,
                raw_episode.name,
            )
            await _report_done(
                on_episode_done,
                [raw_episode],
                {id(raw_episode): uuid} if uuid else {},
            )
            return
        if not is_retryable_ingest_error(exc) or attempt >= MAX_SINGLE_RETRIES:
            logger.error(
                "single episode fallback failed for %s (%s): %s",
                request.body.graph_id,
                raw_episode.name,
                exc,
                exc_info=True,
            )
            raise exc
        delay = attempt * RETRY_DELAY_SECONDS
        logger.warning(
            "single episode retrying for %s (%s, attempt %s/%s) after %ss: %s",
            request.body.graph_id,
            raw_episode.name,
            attempt + 1,
            MAX_SINGLE_RETRIES,
            delay,
            exc,
        )
        await asyncio.sleep(delay)


async def _retry_bulk(
    request: BulkIngestRequest,
    raw_episodes: list[RawEpisode],
    exc: Exception,
    *,
    attempt: int,
    split_depth: int,
    on_episode_done: EpisodeDoneCallback | None = None,
) -> None:
    """Sleep with linear backoff, then retry the whole bulk once more."""
    delay = attempt * RETRY_DELAY_SECONDS
    logger.warning(
        "add_episode_bulk retrying for %s (%s eps, attempt %s/%s) after %ss: %s",
        request.body.graph_id,
        len(raw_episodes),
        attempt + 1,
        MAX_BULK_RETRIES,
        delay,
        exc,
    )
    await asyncio.sleep(delay)
    await add_episode_bulk_resilient(
        request,
        raw_episodes,
        attempt=attempt + 1,
        split_depth=split_depth,
        on_episode_done=on_episode_done,
    )


async def _split_and_retry(
    request: BulkIngestRequest,
    raw_episodes: list[RawEpisode],
    exc: Exception,
    *,
    split_depth: int,
    on_episode_done: EpisodeDoneCallback | None = None,
) -> None:
    """Halve an oversized batch and retry each half independently."""
    midpoint = len(raw_episodes) // 2
    logger.warning(
        "add_episode_bulk splitting batch for %s (%s eps -> %s + %s): %s",
        request.body.graph_id,
        len(raw_episodes),
        midpoint,
        len(raw_episodes) - midpoint,
        exc,
    )
    await add_episode_bulk_resilient(
        request, raw_episodes[:midpoint],
        split_depth=split_depth + 1,
        on_episode_done=on_episode_done,
    )
    await add_episode_bulk_resilient(
        request, raw_episodes[midpoint:],
        split_depth=split_depth + 1,
        on_episode_done=on_episode_done,
    )


async def add_episode_bulk_resilient(
    request: BulkIngestRequest,
    raw_episodes: list[RawEpisode],
    *,
    attempt: int = 1,
    split_depth: int = 0,
    on_episode_done: EpisodeDoneCallback | None = None,
) -> None:
    """Write episodes in bulk, retrying, splitting, then falling back to singles.

    ``on_episode_done`` fires once per successfully written episode, including
    partial successes before a later half fails, so the caller can record
    durable progress (including the placeholder -> real uuid mapping) and skip
    that work on retry. Raises the underlying exception when every strategy is
    exhausted so the ingestion queue can record (and retry) a real failure
    instead of a fake success.
    """
    exc, uuids = await _try_bulk(request, raw_episodes)
    if exc is None:
        logger.info(
            "add_episode_bulk done: %s (%s eps)",
            request.body.graph_id,
            len(raw_episodes),
        )
        await _report_done(on_episode_done, raw_episodes, uuids)
        return
    if is_retryable_ingest_error(exc):
        if attempt >= MAX_BULK_RETRIES:
            raise exc
        await _retry_bulk(
            request,
            raw_episodes,
            exc,
            attempt=attempt,
            split_depth=split_depth,
            on_episode_done=on_episode_done,
        )
        return
    if len(raw_episodes) > 1 and split_depth < MAX_BULK_SPLIT_DEPTH:
        await _split_and_retry(
            request, raw_episodes, exc,
            split_depth=split_depth,
            on_episode_done=on_episode_done,
        )
        return
    for episode in raw_episodes:
        await _add_single_resilient(request, episode, on_episode_done=on_episode_done)
