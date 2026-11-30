"""Regression tests for atomic session-memory chunks and bulk UUID mapping."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import aiosqlite
import pytest
from fastapi import HTTPException

from config import settings
from engine import ingest_queue
from engine.bulk_ingest import _bulk_result_uuids
from engine.ingest_schema import create_schema
from models.memory import AddMemoryRequest
from routers import memory, queue_http

SESSION_ID = "session"
CHUNK_SIZE = 20
CHUNK_LENGTHS = [20, 20, 5]
MESSAGE_COUNT = sum(CHUNK_LENGTHS)
FULL_BATCH_WORK = MESSAGE_COUNT + len(CHUNK_LENGTHS)


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
async def queue(monkeypatch, anyio_backend):
    queue = ingest_queue.IngestQueue(
        db_path=":memory:", graphiti=None, concurrency=2, poll_interval=0.01,
        max_pending=FULL_BATCH_WORK, max_attempts=3, retry_backoff_seconds=0,
    )
    async with aiosqlite.connect(":memory:", isolation_level=None) as conn:
        conn.row_factory = aiosqlite.Row
        await create_schema(conn)
        monkeypatch.setattr(queue, "_conn", conn)
        monkeypatch.setattr(ingest_queue, "_queue", queue)
        yield queue


@pytest.fixture
def memory_request(monkeypatch):
    monkeypatch.setattr(settings, "graph_session_memory_chunk_size", CHUNK_SIZE)
    body = AddMemoryRequest.model_validate({
        "messages": [{"role": "user", "content": str(i)} for i in range(MESSAGE_COUNT)]
    })
    db = SimpleNamespace(execute=AsyncMock(return_value=SimpleNamespace(
        fetchone=AsyncMock(return_value={"session_id": SESSION_ID}),
    )))
    return {"body": body, "request": None, "db": db}


async def _job_rows(queue):
    async with queue._conn.execute("SELECT id, graph_id FROM ingest_jobs ORDER BY id") as cursor:
        return [tuple(row) for row in await cursor.fetchall()]


@pytest.mark.anyio
async def test_memory_enqueues_ordered_chunks_once(queue, memory_request, monkeypatch):
    enqueue = AsyncMock(wraps=queue.enqueue_many)
    monkeypatch.setattr(queue, "enqueue_many", enqueue)

    response = await memory.add_memory(SESSION_ID, **memory_request)

    assert response.ok
    enqueue.assert_awaited_once()
    (jobs,) = enqueue.call_args.args
    assert [len(job.payload["messages"]) for job in jobs] == CHUNK_LENGTHS
    messages = []
    uuids = []
    for job in jobs:
        assert job.payload["session_id"] == SESSION_ID
        assert job.payload["episode_uuids"] == job.episode_uuids
        assert len(job.episode_uuids) == len(job.payload["messages"])
        messages.extend(job.payload["messages"])
        uuids.extend(job.episode_uuids)
    assert messages == [message.model_dump() for message in memory_request["body"].messages]
    assert len(set(uuids)) == MESSAGE_COUNT
    (first_id, first_graph), (second_id, second_graph), (third_id, third_graph) = await _job_rows(queue)
    assert first_id < second_id < third_id
    assert first_graph == second_graph == third_graph == SESSION_ID


@pytest.mark.anyio
async def test_memory_rejects_full_batch_without_partial_inserts(queue, memory_request):
    await queue.enqueue(kind="existing", graph_id="other", payload={})
    before = await _job_rows(queue)

    with pytest.raises(HTTPException) as error:
        await memory.add_memory(SESSION_ID, **memory_request)

    assert error.value.status_code == 429
    assert await _job_rows(queue) == before


@pytest.mark.anyio
async def test_enqueue_many_reuses_live_single_episode_jobs(queue):
    jobs = [
        ingest_queue.EnqueueSpec(
            kind="test", graph_id=SESSION_ID, payload={}, episode_uuids=[uid]
        )
        for uid in ("episode-a", "episode-b")
    ]
    ids = await queue.enqueue_many(jobs)
    assert await queue.enqueue_many(jobs) == ids
    assert await _job_rows(queue) == [(job_id, SESSION_ID) for job_id in ids]


@pytest.mark.anyio
async def test_memory_keeps_request_message_limit(memory_request, monkeypatch):
    monkeypatch.setattr(settings, "graph_max_session_messages", MESSAGE_COUNT - 1)
    enqueue = AsyncMock()
    monkeypatch.setattr(queue_http, "enqueue_jobs", enqueue)

    with pytest.raises(HTTPException) as error:
        await memory.add_memory(SESSION_ID, **memory_request)

    assert error.value.status_code == 422
    enqueue.assert_not_awaited()


@pytest.mark.parametrize("result_count", [1, 2, 3])
def test_bulk_results_require_matching_episode_counts(result_count):
    raw = [object(), object()]
    result = SimpleNamespace(
        episodes=[SimpleNamespace(uuid=f"real-{i}") for i in range(result_count)]
    )
    expected = {id(raw[0]): "real-0", id(raw[1]): "real-1"} if result_count == len(raw) else {}
    assert _bulk_result_uuids(raw, result) == expected
