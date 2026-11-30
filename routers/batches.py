"""Zep Cloud Batch API compatibility endpoints."""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException

from config import settings
from deps import verify_api_key
from engine import zep_batches
from engine.data_ingestion import MAX_DATA_SIZE
from engine.ingest_tasks import KIND_BATCH_ITEM
from engine.zep_batches import (
    BATCH_PARTIAL,
    BATCH_SUCCEEDED,
    BATCH_INVALID,
    ITEM_QUEUED,
    SUPPORTED_ITEM_TYPE,
    BatchItemDetail,
    BatchItemRecord,
    summary as _batch_summary,
)
from models.graph import (
    BatchCreateRequest,
    BatchItemsRequest,
    clamp_cursor,
    clamp_list_limit,
)
from routers.http_status import HTTP_CONFLICT, HTTP_NOT_FOUND, HTTP_UNPROCESSABLE
from routers.queue_http import enqueue_or_429

router = APIRouter(prefix="/api/v2", tags=["batches"], dependencies=[Depends(verify_api_key)])

DEFAULT_PAGE_SIZE = 100

TERMINAL_BATCH_STATUSES = frozenset({BATCH_SUCCEEDED, BATCH_PARTIAL, BATCH_INVALID})


def _validate_item(item: dict) -> None:
    """Reject an item whose content exceeds the ingestion size limit."""
    data = item.get("data") or item.get("content") or ""
    if isinstance(data, str) and len(data) > MAX_DATA_SIZE:
        raise HTTPException(
            status_code=HTTP_UNPROCESSABLE,
            detail=(
                f"Batch item exceeds maximum size of {MAX_DATA_SIZE} characters. "
                "Please chunk large documents before ingestion."
            ),
        )


async def _enqueue_item(batch_id: str, record: BatchItemRecord) -> None:
    """Queue one queued batch item, claiming it before enqueueing.

    The condition-checked ``queued -> processing`` transition makes concurrent
    ``/process`` calls safe: only the caller that wins the transition enqueues
    the job, so one placeholder uuid is never submitted twice. A rejected
    enqueue rolls the item back to ``queued`` so a retry can submit it.
    """
    detail = record.detail
    if detail["status"] != ITEM_QUEUED:
        return
    if record.payload.get("type") != SUPPORTED_ITEM_TYPE:
        await zep_batches.mark_item_failed(
            batch_id,
            detail["item_id"],
            "Only graph_episode items are supported",
        )
        return
    if not await zep_batches.mark_item_processing(batch_id, detail["item_id"]):
        return
    try:
        await enqueue_or_429(
            kind=KIND_BATCH_ITEM,
            graph_id=record.payload.get("graph_id") or batch_id,
            payload=zep_batches.job_payload(batch_id, record),
            episode_uuids=[detail["episode_uuid"]],
        )
    except BaseException:
        await zep_batches.reset_item_to_queued(batch_id, detail["item_id"])
        raise


def _page(limit: int, cursor: int) -> tuple[int, int]:
    """Clamp pagination to the shared list window."""
    return clamp_list_limit(limit), clamp_cursor(cursor)


@router.post("/batches")
async def batch_create(body: BatchCreateRequest | None = None):
    """Create an empty Zep Cloud batch."""
    batch = await zep_batches.create_batch(
        metadata=(body.metadata if body else None),
        ignore_roles=(body.ignore_roles if body else None),
    )
    return _batch_summary(batch)


@router.get("/batches")
async def batch_list(
    *, limit: int = DEFAULT_PAGE_SIZE, cursor: int = 0, status: str | None = None
):
    """List batches, insertion order first."""
    limit, cursor = _page(limit, cursor)
    batches = await zep_batches.list_batches(
        limit=limit, cursor=cursor, status=status
    )
    return {"batches": [_batch_summary(batch) for batch in batches], "next_cursor": None}


@router.post("/batches/{batch_id}/items")
async def batch_add_items(batch_id: str, body: BatchItemsRequest):
    """Append items to a draft batch.

    The editable check happens inside the store's write transaction, so a
    concurrent ``/process`` cannot move the batch to ``processing`` between the
    check and the inserts.
    """
    for item in body.items:
        _validate_item(item)
    try:
        details: list[BatchItemDetail] = await zep_batches.add_items(
            batch_id,
            body.items,
            max_items=settings.graph_max_batch_size,
        )
    except zep_batches.BatchNotFoundError as exc:
        raise HTTPException(status_code=HTTP_NOT_FOUND, detail="Batch not found") from exc
    except zep_batches.BatchNotEditableError as exc:
        raise HTTPException(
            status_code=HTTP_CONFLICT, detail="Batch is no longer editable"
        ) from exc
    except zep_batches.BatchTooLargeError as exc:
        raise HTTPException(
            status_code=HTTP_UNPROCESSABLE, detail=str(exc)
        ) from exc
    return details


@router.post("/batches/{batch_id}/process")
async def batch_process(batch_id: str):
    """Queue every not-yet-submitted item, one job per item.

    Items of different graphs ingest in parallel while items of the same graph
    stay serialised by the queue. A full backlog raises 429 and the caller may
    retry: already-submitted items are skipped, so retries do not duplicate work.
    """
    batch = await zep_batches.get_batch(batch_id)
    if batch is None:
        raise HTTPException(status_code=HTTP_NOT_FOUND, detail="Batch not found")
    if batch.status in TERMINAL_BATCH_STATUSES:
        return _batch_summary(batch)

    if await zep_batches.mark_batch_processing(batch_id) is None:
        # Deleted between the read above and the transition.
        raise HTTPException(status_code=HTTP_NOT_FOUND, detail="Batch not found")
    # A crashed/queue-full submission can leave items ``processing`` with no
    # live job; retrying /process must pick those up instead of skipping them.
    await zep_batches.requeue_orphaned_items(batch_id)
    for record in await zep_batches.get_items(batch_id):
        await _enqueue_item(batch_id, record)
    updated = await zep_batches.get_batch(batch_id)
    if updated is None:
        raise HTTPException(status_code=HTTP_NOT_FOUND, detail="Batch not found")
    return _batch_summary(updated)


@router.get("/batches/{batch_id}")
async def batch_get(batch_id: str):
    """Return one batch's summary."""
    batch = await zep_batches.get_batch(batch_id)
    if batch is None:
        raise HTTPException(status_code=HTTP_NOT_FOUND, detail="Batch not found")
    return _batch_summary(batch)


@router.delete("/batches/{batch_id}")
async def batch_delete(batch_id: str):
    """Delete a draft or terminal batch and cascade its items.

    A ``processing`` batch is refused with 409: its items are still owned by
    running ingest jobs, which would otherwise update a deleted row.
    """
    try:
        await zep_batches.delete_batch(batch_id)
    except zep_batches.BatchNotFoundError as exc:
        raise HTTPException(status_code=HTTP_NOT_FOUND, detail="Batch not found") from exc
    except zep_batches.BatchNotDeletableError as exc:
        raise HTTPException(
            status_code=HTTP_CONFLICT, detail="Processing batches cannot be deleted"
        ) from exc
    return {"success": True}


@router.get("/batches/{batch_id}/items")
async def batch_list_items(
    batch_id: str,
    *,
    limit: int = DEFAULT_PAGE_SIZE,
    cursor: int = 0,
    status: str | None = None,
):
    """List one batch's item details."""
    batch = await zep_batches.get_batch(batch_id)
    if batch is None:
        raise HTTPException(status_code=HTTP_NOT_FOUND, detail="Batch not found")
    limit, cursor = _page(limit, cursor)
    items = await zep_batches.list_items(
        batch_id, limit=limit, cursor=cursor, status=status
    )
    return {"items": items, "next_cursor": None}
