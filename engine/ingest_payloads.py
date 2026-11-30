"""Typed payload shapes stored in ``ingest_jobs.payload``.

The queue persists JSON, so the payload keys are shared between the routers
(producers) and the handlers (consumers). Declaring them once here keeps the
two sides from drifting apart.
"""

from __future__ import annotations

from typing import TypedDict


class EpisodeItem(TypedDict):
    """One episode as handed to the queue by ``/graph`` or ``/graph-batch``."""

    uuid: str
    name: str
    content: str
    source: str
    source_description: str | None
    reference_time: str


class EpisodesPayload(TypedDict):
    """Payload of a ``KIND_EPISODES`` job (single or bulk mode)."""

    graph_id: str
    user_id: str | None
    mode: str
    episodes: list[EpisodeItem]


class SessionMemoryPayload(TypedDict):
    """Payload of a ``KIND_SESSION_MEMORY`` job.

    ``episode_uuids`` is parallel to ``messages``: it gives every message a
    stable identity so a retried job skips the messages it already wrote.
    """

    session_id: str
    messages: list[dict]
    episode_uuids: list[str]


class BatchItemPayload(TypedDict):
    """Payload of a ``KIND_BATCH_ITEM`` job."""

    batch_id: str
    item_id: str
    graph_id: str
    data: str
    data_type: str
    source_description: str
    created_at: str | None
    user_id: str | None
    # Placeholder uuid created with the item; retries and delete/cancel use it.
    episode_uuid: str
