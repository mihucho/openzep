"""Durable Zep Cloud Batch API state (``/api/v2/batches``).

Batch and item status used to live in a process-local dict. That broke the
multi-process contract of the ingestion queue: a ``batch_item`` job claimed by a
different process could not see (or update) the item, so the batch stayed
``processing`` forever, and a redelivered job re-wrote the episode. Both tables
now live in the same SQLite database as the queue, and every state transition is
a short transaction, so updates are visible across processes and survive a
restart.

Retention
---------
Draft, ``succeeded``, ``partial`` and ``invalid`` batches can be deleted with
``DELETE /api/v2/batches/{id}``; the delete is a condition-checked transaction
that cascades to ``batch_items``. A ``processing`` batch is protected (409)
because its items are still owned by running ingest jobs.
"""

from __future__ import annotations

import asyncio
import json
import logging
import uuid as uuid_lib
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, TypedDict

import aiosqlite

from engine.ingest_payloads import BatchItemPayload
from engine.ingest_queue import QueueFullError
from engine.ingest_types import STATUS_CANCELLED as JOB_CANCELLED
from engine.ingest_types import STATUS_FAILED as JOB_FAILED
from engine.sqlite_utils import BUSY_TIMEOUT_MS, execute_retrying, set_wal, transaction
from engine.time_utils import now_iso

logger = logging.getLogger(__name__)

# Batch lifecycle states (mirrors the Zep Cloud Batch API response values).
BATCH_DRAFT = "draft"
BATCH_PROCESSING = "processing"
BATCH_SUCCEEDED = "succeeded"
BATCH_PARTIAL = "partial"
BATCH_INVALID = "invalid"

# Per-item states. ``cancelled`` is terminal: a cancelled episode must not keep
# the batch in ``processing`` forever.
ITEM_QUEUED = "queued"
ITEM_PROCESSING = "processing"
ITEM_SUCCEEDED = "succeeded"
ITEM_FAILED = "failed"
ITEM_CANCELLED = "cancelled"

# The Zep Batch API item type this service can ingest.
SUPPORTED_ITEM_TYPE = "graph_episode"

TERMINAL_ITEM_STATUSES = frozenset(
    {ITEM_SUCCEEDED, ITEM_FAILED, ITEM_CANCELLED}
)

# Statuses of ingest jobs that still own an item. Shared with the ingestion
# queue tables in the same SQLite database.
LIVE_JOB_STATUSES = ("pending", "running")

# Batches whose item rows are not owned by any running ingest job.
DELETABLE_BATCH_STATUSES = frozenset(
    {BATCH_DRAFT, BATCH_SUCCEEDED, BATCH_PARTIAL, BATCH_INVALID}
)

CREATE_BATCH_STATES = """
CREATE TABLE IF NOT EXISTS batch_states (
    batch_id TEXT PRIMARY KEY,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    processed_at TEXT,
    completed_at TEXT,
    status TEXT NOT NULL,
    metadata TEXT,
    ignore_roles TEXT
)
"""

CREATE_BATCH_ITEMS = """
CREATE TABLE IF NOT EXISTS batch_items (
    batch_id TEXT NOT NULL,
    item_id TEXT PRIMARY KEY,
    sequence_index INTEGER NOT NULL,
    payload TEXT NOT NULL,
    kind TEXT,
    status TEXT NOT NULL,
    graph_id TEXT,
    thread_id TEXT,
    user_id TEXT,
    episode_uuid TEXT NOT NULL,
    result_uuid TEXT,
    error TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
)
"""

CREATE_BATCH_INDEXES = (
    "CREATE INDEX IF NOT EXISTS idx_batch_items_batch "
    "ON batch_items (batch_id, sequence_index)",
    "CREATE INDEX IF NOT EXISTS idx_batch_states_status ON batch_states (status)",
)


class BatchItemDetail(TypedDict):
    """Wire shape of one batch item (``GET /batches/{id}/items``)."""

    item_id: str
    sequence_index: int
    kind: str | None
    status: str
    graph_id: str | None
    thread_id: str | None
    user_id: str | None
    episode_uuid: str
    result_uuid: str | None
    error: dict[str, str] | None
    created_at: str
    updated_at: str


@dataclass(frozen=True)
class BatchState:
    """Summary view of one batch."""

    batch_id: str
    created_at: str
    updated_at: str
    processed_at: str | None = None
    completed_at: str | None = None
    status: str = BATCH_DRAFT
    metadata: Any = None
    ignore_roles: Any = None
    item_count: int = 0


@dataclass(frozen=True)
class BatchItemRecord:
    """An item's original payload plus its durable state."""

    payload: dict[str, Any]
    detail: BatchItemDetail


_conn: aiosqlite.Connection | None = None
_db_path: str | None = None
_lock = asyncio.Lock()


class BatchNotFoundError(LookupError):
    """Raised when a batch id does not exist."""


class BatchNotEditableError(RuntimeError):
    """Raised when items are added to a batch that is no longer ``draft``."""


class BatchNotDeletableError(RuntimeError):
    """Raised when a batch still owns running ingest work (``processing``)."""


class BatchTooLargeError(RuntimeError):
    """Raised when adding items would exceed the configured batch size cap."""


async def init_store(db_path: str) -> None:
    """Open (or reopen) the batch store against ``db_path``."""
    global _conn, _db_path
    async with _lock:
        if _conn is not None and _db_path == db_path:
            return
        if _conn is not None:
            await _conn.close()
            _conn = None
        conn = await aiosqlite.connect(db_path, isolation_level=None)
        try:
            conn.row_factory = aiosqlite.Row
            await conn.execute(f"PRAGMA busy_timeout={BUSY_TIMEOUT_MS}")
            await set_wal(conn)
            await execute_retrying(conn, CREATE_BATCH_STATES)
            await execute_retrying(conn, CREATE_BATCH_ITEMS)
            for statement in CREATE_BATCH_INDEXES:
                await execute_retrying(conn, statement)
        except BaseException:
            await conn.close()
            raise
        _conn = conn
        _db_path = db_path
        logger.info("Batch store initialized at %s", db_path)


async def close_store() -> None:
    """Close the batch store (tests and process shutdown)."""
    global _conn, _db_path
    async with _lock:
        conn = _conn
        _conn = None
        _db_path = None
    if conn is not None:
        await conn.close()


def _require_conn() -> aiosqlite.Connection:
    if _conn is None:
        raise RuntimeError(
            "Batch store is not initialized; call init_store in the app lifespan"
        )
    return _conn


def _row_to_detail(row: aiosqlite.Row) -> BatchItemDetail:
    error = row["error"]
    return BatchItemDetail(
        item_id=row["item_id"],
        sequence_index=int(row["sequence_index"]),
        kind=row["kind"],
        status=row["status"],
        graph_id=row["graph_id"],
        thread_id=row["thread_id"],
        user_id=row["user_id"],
        episode_uuid=row["episode_uuid"],
        result_uuid=row["result_uuid"],
        error={"message": error} if error else None,
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def _row_to_batch(row: aiosqlite.Row) -> BatchState:
    return BatchState(
        batch_id=row["batch_id"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        processed_at=row["processed_at"],
        completed_at=row["completed_at"],
        status=row["status"],
        metadata=json.loads(row["metadata"]) if row["metadata"] else None,
        ignore_roles=json.loads(row["ignore_roles"]) if row["ignore_roles"] else None,
        item_count=int(row["item_count"]),
    )


_BATCH_SELECT = (
    "SELECT b.batch_id, b.created_at, b.updated_at, b.processed_at, b.completed_at, "
    "b.status, b.metadata, b.ignore_roles, "
    "(SELECT COUNT(*) FROM batch_items i WHERE i.batch_id = b.batch_id) AS item_count "
    "FROM batch_states b"
)


async def create_batch(
    *, metadata: Any = None, ignore_roles: Any = None
) -> BatchState:
    """Create one empty draft batch."""
    conn = _require_conn()
    now = now_iso()
    batch_id = str(uuid_lib.uuid4())
    async with _lock:
        await execute_retrying(
            conn,
            "INSERT INTO batch_states (batch_id, created_at, updated_at, status, "
            "metadata, ignore_roles) VALUES (?, ?, ?, ?, ?, ?)",
            (
                batch_id,
                now,
                now,
                BATCH_DRAFT,
                json.dumps(metadata) if metadata is not None else None,
                json.dumps(ignore_roles) if ignore_roles is not None else None,
            ),
        )
    batch = await get_batch(batch_id)
    assert batch is not None
    return batch


async def get_batch(batch_id: str) -> BatchState | None:
    """Return one batch summary, or ``None`` when unknown."""
    conn = _require_conn()
    async with _lock:
        cursor = await conn.execute(
            _BATCH_SELECT + " WHERE b.batch_id = ?", (batch_id,)
        )
        row = await cursor.fetchone()
        await cursor.close()
    return _row_to_batch(row) if row else None


async def list_batches(
    *, limit: int, cursor: int, status: str | None = None
) -> list[BatchState]:
    """Return a page of batches, newest creation last (insertion order)."""
    conn = _require_conn()
    sql = _BATCH_SELECT
    params: list[Any] = []
    if status is not None:
        sql += " WHERE b.status = ?"
        params.append(status)
    sql += " ORDER BY b.rowid LIMIT ? OFFSET ?"
    params.extend([limit, cursor])
    async with _lock:
        cursor_row = await conn.execute(sql, tuple(params))
        try:
            rows = await cursor_row.fetchall()
        finally:
            await cursor_row.close()
    return [_row_to_batch(row) for row in rows]


async def delete_batch(batch_id: str) -> bool:
    """Delete a batch and cascade to its items in one transaction.

    Draft and terminal batches are deletable; a ``processing`` batch still owns
    running ingest jobs, so deleting it would orphan their item updates. Raises
    :class:`BatchNotFoundError` or :class:`BatchNotDeletableError` otherwise.
    """
    conn = _require_conn()
    async with _lock:
        async with transaction(conn):
            cursor = await conn.execute(
                "SELECT status FROM batch_states WHERE batch_id = ?", (batch_id,)
            )
            row = await cursor.fetchone()
            await cursor.close()
            if row is None:
                raise BatchNotFoundError(batch_id)
            if row["status"] not in DELETABLE_BATCH_STATUSES:
                raise BatchNotDeletableError(row["status"])
            await conn.execute("DELETE FROM batch_items WHERE batch_id = ?", (batch_id,))
            placeholders = ", ".join("?" for _ in DELETABLE_BATCH_STATUSES)
            cursor = await conn.execute(
                f"DELETE FROM batch_states WHERE batch_id = ? "
                f"AND status IN ({placeholders})",
                (batch_id, *DELETABLE_BATCH_STATUSES),
            )
            deleted = (cursor.rowcount or 0) == 1
            await cursor.close()
            if not deleted:
                raise BatchNotDeletableError(row["status"])
    return True


async def add_items(
    batch_id: str,
    items: list[dict[str, Any]],
    *,
    max_items: int | None = None,
) -> list[BatchItemDetail]:
    """Append raw items to a draft batch and return their details.

    The draft check and the inserts share one transaction, so a batch that moves
    to ``processing`` between the caller's read and this call is rejected
    instead of being modified mid-flight. ``max_items`` bounds the total number
    of items in one batch so a single request cannot enqueue unbounded graph
    work (the ingest queue's backpressure counts jobs, not episodes).
    """
    conn = _require_conn()
    now = now_iso()
    async with _lock:
        async with transaction(conn):
            details = await _add_items_unlocked(
                conn, batch_id, items, max_items=max_items, now=now
            )
    return details


async def _add_items_unlocked(
    conn: aiosqlite.Connection,
    batch_id: str,
    items: list[dict[str, Any]],
    *,
    max_items: int | None,
    now: str,
) -> list[BatchItemDetail]:
    """Validate the draft/size and insert items inside the caller's transaction."""
    cursor = await conn.execute(
        "SELECT status FROM batch_states WHERE batch_id = ?", (batch_id,)
    )
    row = await cursor.fetchone()
    await cursor.close()
    if row is None:
        raise BatchNotFoundError(batch_id)
    if row["status"] != BATCH_DRAFT:
        raise BatchNotEditableError(row["status"])
    cursor = await conn.execute(
        "SELECT COUNT(*) AS c FROM batch_items WHERE batch_id = ?", (batch_id,)
    )
    sequence_index = int((await cursor.fetchone())["c"])
    await cursor.close()
    if max_items is not None and sequence_index + len(items) > max_items:
        raise BatchTooLargeError(
            f"batch would contain {sequence_index + len(items)} items; "
            f"the configured maximum is {max_items}"
        )
    details: list[BatchItemDetail] = []
    # Append in request order; sequence_index keeps the caller's ordering
    # even when items are later listed with a filter.
    for item in items:
        details.append(
            await _insert_item_unlocked(
                conn,
                batch_id,
                sequence_index=sequence_index,
                item=item,
                now=now,
            )
        )
        sequence_index += 1
    await conn.execute(
        "UPDATE batch_states SET updated_at = ? WHERE batch_id = ?",
        (now, batch_id),
    )
    return details


async def _insert_item_unlocked(
    conn: aiosqlite.Connection,
    batch_id: str,
    *,
    sequence_index: int,
    item: dict[str, Any],
    now: str,
) -> BatchItemDetail:
    """Insert one queued item row and return its detail view."""
    item_id = str(uuid_lib.uuid4())
    detail = BatchItemDetail(
        item_id=item_id,
        sequence_index=sequence_index,
        kind=item.get("type"),
        status=ITEM_QUEUED,
        graph_id=item.get("graph_id"),
        thread_id=item.get("thread_id"),
        user_id=item.get("user_id"),
        episode_uuid=str(uuid_lib.uuid4()),
        result_uuid=None,
        error=None,
        created_at=now,
        updated_at=now,
    )
    await conn.execute(
        "INSERT INTO batch_items (batch_id, item_id, sequence_index, payload, "
        "kind, status, graph_id, thread_id, user_id, episode_uuid, result_uuid, "
        "error, created_at, updated_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, ?, ?)",
        (
            batch_id,
            item_id,
            sequence_index,
            json.dumps(item, ensure_ascii=False),
            detail["kind"],
            detail["status"],
            detail["graph_id"],
            detail["thread_id"],
            detail["user_id"],
            detail["episode_uuid"],
            now,
            now,
        ),
    )
    return detail


async def get_items(batch_id: str) -> list[BatchItemRecord]:
    """Return every item of a batch with its original payload."""
    conn = _require_conn()
    async with _lock:
        rows = await (
            await conn.execute(
                "SELECT * FROM batch_items WHERE batch_id = ? ORDER BY sequence_index",
                (batch_id,),
            )
        ).fetchall()
    return [
        BatchItemRecord(
            payload=json.loads(row["payload"]), detail=_row_to_detail(row)
        )
        for row in rows
    ]


async def list_items(
    batch_id: str,
    *,
    limit: int,
    cursor: int,
    status: str | None = None,
) -> list[BatchItemDetail]:
    """Return a page of batch item details."""
    conn = _require_conn()
    sql = "SELECT * FROM batch_items WHERE batch_id = ?"
    params: list[Any] = [batch_id]
    if status is not None:
        sql += " AND status = ?"
        params.append(status)
    sql += " ORDER BY sequence_index LIMIT ? OFFSET ?"
    params.extend([limit, cursor])
    async with _lock:
        cursor_row = await conn.execute(sql, tuple(params))
        try:
            rows = await cursor_row.fetchall()
        finally:
            await cursor_row.close()
    return [_row_to_detail(row) for row in rows]


async def get_item(batch_id: str, item_id: str) -> BatchItemDetail | None:
    """Return one item's durable state, or ``None`` when unknown."""
    conn = _require_conn()
    async with _lock:
        cursor = await conn.execute(
            "SELECT * FROM batch_items WHERE item_id = ? AND batch_id = ?",
            (item_id, batch_id),
        )
        row = await cursor.fetchone()
        await cursor.close()
    return _row_to_detail(row) if row else None


async def mark_batch_processing(batch_id: str) -> BatchState | None:
    """Move a draft batch to ``processing``; other statuses are untouched.

    An empty batch has nothing to ingest, so it is finalised immediately instead
    of staying ``processing`` forever (which would also make it undeletable).
    """
    conn = _require_conn()
    now = now_iso()
    async with _lock:
        async with transaction(conn):
            cursor = await execute_retrying(
                conn,
                "UPDATE batch_states SET status = ?, processed_at = COALESCE(processed_at, ?), "
                "updated_at = ? WHERE batch_id = ? AND status = ?",
                (BATCH_PROCESSING, now, now, batch_id, BATCH_DRAFT),
            )
            changed = (cursor.rowcount or 0) > 0
            await cursor.close()
            if changed:
                await _finalize_unlocked(conn, batch_id, now)
    return await get_batch(batch_id)


async def mark_item_processing(batch_id: str, item_id: str) -> bool:
    """Claim a queued item for submission; ``False`` when it is not queued.

    The conditional transition is what makes ``/process`` idempotent across
    concurrent callers: only one of them can move ``queued`` to ``processing``
    and therefore only one of them enqueues the job.
    """
    return await _set_item_status(
        batch_id,
        item_id,
        ITEM_PROCESSING,
        allowed_from=(ITEM_QUEUED,),
    )


async def reset_item_to_queued(batch_id: str, item_id: str) -> bool:
    """Undo a submission claim after enqueue failed (429/backpressure)."""
    return await _set_item_status(
        batch_id,
        item_id,
        ITEM_QUEUED,
        allowed_from=(ITEM_PROCESSING,),
    )


async def mark_item_succeeded(
    batch_id: str, item_id: str, episode_uuid: str
) -> bool:
    """Record one item's real episode uuid and finalise when complete.

    A failed item is terminal and is not overwritten; a succeeded item is
    idempotently returned by the handler before this write.
    """
    return await _set_item_status(
        batch_id,
        item_id,
        ITEM_SUCCEEDED,
        result_uuid=episode_uuid,
        allowed_from=(ITEM_QUEUED, ITEM_PROCESSING),
    )


async def mark_item_failed(batch_id: str, item_id: str, message: str) -> bool:
    """Record one item's permanent failure and finalise when complete.

    Idempotent and never overrides a succeeded item, so a late failure cannot
    turn a written episode into a failed one.
    """
    return await _set_item_status(
        batch_id,
        item_id,
        ITEM_FAILED,
        error=message,
        allowed_from=(ITEM_QUEUED, ITEM_PROCESSING),
    )


async def mark_item_cancelled(batch_id: str, item_id: str) -> bool:
    """Cancel one item's queued episode and finalise when complete.

    Used when the caller cancels the episode of a ``batch_item`` job: without
    this transition the item (and therefore the batch) would stay
    ``processing`` forever because the handler never runs.
    """
    return await _set_item_status(
        batch_id,
        item_id,
        ITEM_CANCELLED,
        allowed_from=(ITEM_QUEUED, ITEM_PROCESSING),
    )


async def mark_item_deleted(batch_id: str, item_id: str) -> bool:
    """Cancel an item whose recorded graph episode was deleted by the caller."""
    return await _set_item_status(
        batch_id,
        item_id,
        ITEM_CANCELLED,
        error="Episode deleted",
        allowed_from=(ITEM_QUEUED, ITEM_PROCESSING, ITEM_SUCCEEDED),
    )


async def _set_item_status(
    batch_id: str,
    item_id: str,
    status: str,
    *,
    allowed_from: tuple[str, ...],
    result_uuid: str | None = None,
    error: str | None = None,
) -> bool:
    """Apply a conditional item transition and recompute the batch status."""
    conn = _require_conn()
    now = now_iso()
    placeholders = ", ".join("?" for _ in allowed_from)
    async with _lock:
        async with transaction(conn):
            cursor = await conn.execute(
                "UPDATE batch_items SET status = ?, updated_at = ?, "
                "result_uuid = COALESCE(?, result_uuid), error = COALESCE(?, error) "
                f"WHERE item_id = ? AND batch_id = ? AND status IN ({placeholders})",
                (status, now, result_uuid, error, item_id, batch_id, *allowed_from),
            )
            changed = (cursor.rowcount or 0) > 0
            await cursor.close()
            if not changed:
                return False
            await conn.execute(
                "UPDATE batch_states SET updated_at = ? WHERE batch_id = ?",
                (now, batch_id),
            )
            if status in TERMINAL_ITEM_STATUSES:
                await _finalize_unlocked(conn, batch_id, now)
    return True


async def _finalize_unlocked(
    conn: aiosqlite.Connection, batch_id: str, now: str
) -> None:
    """Mark the batch terminal once every item has a terminal status."""
    cursor = await conn.execute(
        "SELECT COUNT(*) AS total, COUNT(CASE WHEN status NOT IN (?, ?, ?) THEN 1 END) "
        "AS nonterminal, COUNT(CASE WHEN status = ? THEN 1 END) AS succeeded "
        "FROM batch_items WHERE batch_id = ?",
        (*TERMINAL_ITEM_STATUSES, ITEM_SUCCEEDED, batch_id),
    )
    counts = await cursor.fetchone()
    await cursor.close()
    if counts["total"] == 0:
        # Empty batch: nothing to ingest, so it is terminal immediately.
        await conn.execute(
            "UPDATE batch_states SET status = ?, completed_at = ?, updated_at = ? "
            "WHERE batch_id = ? AND status = ?",
            (BATCH_SUCCEEDED, now, now, batch_id, BATCH_PROCESSING),
        )
        return
    if counts["nonterminal"]:
        return
    batch_status = (
        BATCH_SUCCEEDED
        if counts["succeeded"] == counts["total"]
        else BATCH_PARTIAL
    )
    # Only a ``processing`` batch may become terminal; a re-entrant call must
    # not rewrite a batch that already finalised.
    await conn.execute(
        "UPDATE batch_states SET status = ?, completed_at = ?, updated_at = ? "
        "WHERE batch_id = ? AND status = ?",
        (batch_status, now, now, batch_id, BATCH_PROCESSING),
    )


def job_payload(batch_id: str, record: BatchItemRecord) -> BatchItemPayload:
    """Build the ``batch_item`` queue payload for one stored item."""
    item = record.payload
    detail = record.detail
    return BatchItemPayload(
        batch_id=batch_id,
        item_id=detail["item_id"],
        graph_id=item.get("graph_id") or "",
        data=item.get("data") or item.get("content") or "",
        data_type=item.get("data_type") or "text",
        source_description=item.get("source_description") or "batch",
        created_at=item.get("created_at"),
        user_id=item.get("user_id"),
        episode_uuid=detail["episode_uuid"],
    )


async def recover_orphaned_items() -> list[tuple[str, BatchItemRecord]]:
    """Repair ``processing``/``queued`` items that no live ingest job owns.

    ``/process`` marks an item ``processing`` and then inserts its ingest job.
    A crash between those two steps leaves an item whose job never existed; a
    crash after the batch was moved to ``processing`` but before its first item
    was submitted leaves ``queued`` items that would otherwise keep the batch
    stuck forever. Startup calls this to move finished/cancelled items to their
    real terminal state and returns the rest so the caller can re-enqueue them.
    """
    conn = _require_conn()
    now = now_iso()
    async with _lock:
        async with transaction(conn):
            return await _recover_orphans_unlocked(conn, now)


async def _select_orphans_unlocked(
    conn: aiosqlite.Connection, batch_id: str | None
) -> list[aiosqlite.Row]:
    """Select processing/queued items of processing batches with no live job."""
    cursor = await conn.execute(
        "SELECT i.* FROM batch_items i "
        "JOIN batch_states b ON b.batch_id = i.batch_id "
        "WHERE i.status IN (?, ?) AND b.status = ? "
        "AND (? IS NULL OR i.batch_id = ?) AND NOT EXISTS ("
        "SELECT 1 FROM ingest_job_episodes e "
        "JOIN ingest_jobs j ON j.id = e.job_id "
        "WHERE e.episode_uuid = i.episode_uuid "
        "AND j.status IN (?, ?))",
        (
            ITEM_PROCESSING,
            ITEM_QUEUED,
            BATCH_PROCESSING,
            batch_id,
            batch_id,
            *LIVE_JOB_STATUSES,
        ),
    )
    rows = await cursor.fetchall()
    await cursor.close()
    return rows


async def _recover_orphans_unlocked(
    conn: aiosqlite.Connection, now: str, *, batch_id: str | None = None
) -> list[tuple[str, BatchItemRecord]]:
    """Repair every selected orphan and return the ones needing re-enqueue."""
    resumable: list[tuple[str, BatchItemRecord]] = []
    touched: set[str] = set()
    for row in await _select_orphans_unlocked(conn, batch_id):
        record = await _repair_orphan_unlocked(conn, row, now)
        if record is None:
            touched.add(row["batch_id"])
        else:
            resumable.append(record)
    for touched_id in touched:
        await _finalize_unlocked(conn, touched_id, now)
    return resumable


async def _repair_orphan_unlocked(
    conn: aiosqlite.Connection, row: aiosqlite.Row, now: str
) -> tuple[str, BatchItemRecord] | None:
    """Finalise one orphan, or return its record when it must be re-enqueued."""
    cursor = await conn.execute(
        "SELECT e.done, e.cancelled, e.result_uuid, "
        "j.status AS job_status, j.last_error "
        "FROM ingest_job_episodes e LEFT JOIN ingest_jobs j ON j.id = e.job_id "
        "WHERE e.episode_uuid = ?",
        (row["episode_uuid"],),
    )
    progress = await cursor.fetchone()
    await cursor.close()
    if progress is None:
        return _resumable_record(row)
    if progress["cancelled"]:
        status, result_uuid, error = ITEM_CANCELLED, None, None
    elif progress["done"]:
        status, result_uuid, error = ITEM_SUCCEEDED, progress["result_uuid"], None
    elif progress["job_status"] == JOB_FAILED:
        # The queue already exhausted its attempts; re-enqueueing would reset
        # the retry budget and replay a permanently failed item on every start.
        status = ITEM_FAILED
        result_uuid = None
        error = progress["last_error"] or "ingest job failed"
    elif progress["job_status"] == JOB_CANCELLED:
        status, result_uuid, error = ITEM_CANCELLED, None, None
    else:
        return _resumable_record(row)
    await conn.execute(
        "UPDATE batch_items SET status = ?, "
        "result_uuid = COALESCE(?, result_uuid), error = COALESCE(?, error), "
        "updated_at = ? WHERE item_id = ? AND batch_id = ? AND status IN (?, ?)",
        (
            status,
            result_uuid,
            error,
            now,
            row["item_id"],
            row["batch_id"],
            ITEM_PROCESSING,
            ITEM_QUEUED,
        ),
    )
    return None


def _resumable_record(row: aiosqlite.Row) -> tuple[str, BatchItemRecord]:
    """Build the re-enqueue record for an orphan without terminal progress."""
    return (
        row["batch_id"],
        BatchItemRecord(
            payload=json.loads(row["payload"]),
            detail=_row_to_detail(row),
        ),
    )


async def requeue_orphaned_items(batch_id: str) -> int:
    """Repair terminal orphans and return the number moved back to queued.

    Used by ``/process`` retries: startup recovery may have left an item
    ``processing`` because the queue was full, and the normal loop only submits
    ``queued`` items. Items with a live pending/running job are left untouched.
    """
    conn = _require_conn()
    now = now_iso()
    requeued = 0
    async with _lock:
        async with transaction(conn):
            # The queue tables live in the same database, but a batch-only
            # caller (tests, a maintenance script) may not have started the
            # queue yet. Without them we cannot know whether a job is live, so
            # leave processing items alone.
            cursor = await conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
                ("ingest_jobs",),
            )
            has_queue = await cursor.fetchone() is not None
            await cursor.close()
            if not has_queue:
                return 0
            orphans = await _recover_orphans_unlocked(conn, now, batch_id=batch_id)
            for _, record in orphans:
                cursor = await conn.execute(
                    "UPDATE batch_items SET status = ?, updated_at = ? "
                    "WHERE item_id = ? AND batch_id = ? AND status = ?",
                    (ITEM_QUEUED, now, record.detail["item_id"], batch_id, ITEM_PROCESSING),
                )
                requeued += cursor.rowcount or 0
                await cursor.close()
    return requeued


async def resume_orphaned_items(
    enqueue: Callable[..., Awaitable[int]], *, kind: str
) -> int:
    """Re-enqueue recovered orphaned items and return how many were queued.

    Any enqueue failure is logged and the item is left ``processing``/``queued``
    so the next startup retries it; one bad item must not abort application
    startup. Marking it failed would silently drop work the API already accepted.
    """
    queued = 0
    for batch_id, record in await recover_orphaned_items():
        try:
            if record.payload.get("type") != SUPPORTED_ITEM_TYPE:
                # Recovery bypasses the router's submission check; an unsupported
                # item left behind by an older release must not be written as an
                # episode now.
                await mark_item_failed(
                    batch_id,
                    record.detail["item_id"],
                    "Only graph_episode items are supported",
                )
                continue
            await enqueue(
                kind=kind,
                graph_id=record.payload.get("graph_id") or batch_id,
                payload=job_payload(batch_id, record),
                episode_uuids=[record.detail["episode_uuid"]],
            )
            queued += 1
        except QueueFullError:
            logger.error(
                "could not resume batch item %s of batch %s: ingest backlog is full",
                record.detail["item_id"],
                batch_id,
            )
        except Exception:
            logger.exception(
                "could not resume batch item %s of batch %s",
                record.detail["item_id"],
                batch_id,
            )
    return queued


def summary(batch: BatchState) -> dict[str, Any]:
    """Serialise a batch for the Zep Cloud API response shape."""
    return {
        "batch_id": batch.batch_id,
        "created_at": batch.created_at,
        "updated_at": batch.updated_at,
        "processed_at": batch.processed_at,
        "completed_at": batch.completed_at,
        "status": batch.status,
        "item_count": batch.item_count,
        "metadata": batch.metadata,
        "ignore_roles": batch.ignore_roles,
    }
