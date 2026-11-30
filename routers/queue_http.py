"""HTTP translation shared by routers that enqueue graph writes."""

from __future__ import annotations

from typing import Any

from fastapi import HTTPException

from engine.ingest_queue import EnqueueSpec, QueueFullError, enqueue_job, enqueue_jobs

QUEUE_FULL_STATUS = 429


async def enqueue_or_429(**kwargs: Any) -> int:
    """Enqueue an ingest job, translating backpressure into HTTP 429."""
    try:
        return await enqueue_job(**kwargs)
    except QueueFullError as exc:
        raise HTTPException(status_code=QUEUE_FULL_STATUS, detail=str(exc)) from exc


async def enqueue_many_or_429(jobs: list[EnqueueSpec]) -> list[int]:
    """Enqueue jobs atomically, translating backpressure into HTTP 429."""
    try:
        return await enqueue_jobs(jobs)
    except QueueFullError as exc:
        raise HTTPException(status_code=QUEUE_FULL_STATUS, detail=str(exc)) from exc
