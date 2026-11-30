"""Regression tests for bounded ingestion work and lease fencing."""

import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import aiosqlite
import pytest
from fastapi import HTTPException
from graphiti_core.llm_client.errors import RateLimitError

from config import settings
from engine import bulk_ingest, graphiti_engine, ingest_queue, ingest_tasks, zep_batches
from engine.ingest_schema import create_schema
from engine.ingest_types import IngestJob, MutationTimeoutError, QueueFullError
from engine.sqlite_utils import transaction
from engine.time_utils import now_iso
from models.memory import AddMemoryRequest
from routers import memory


@pytest.fixture
def anyio_backend():
    return "asyncio"


@asynccontextmanager
async def queue_store():
    """Open a real SQLite queue store without background workers."""
    queue = ingest_queue.IngestQueue(
        db_path=":memory:", graphiti=None, concurrency=2, poll_interval=0.01,
        max_pending=5, max_attempts=3, retry_backoff_seconds=0,
    )
    async with aiosqlite.connect(":memory:", isolation_level=None) as conn:
        conn.row_factory = aiosqlite.Row
        await create_schema(conn)
        queue._conn = conn
        yield queue, conn


def test_graphiti_coroutines(monkeypatch):
    graphiti = Mock()
    monkeypatch.setattr(graphiti_engine, "Graphiti", graphiti)
    monkeypatch.setattr(graphiti_engine, "Neo4jDriver", Mock())
    s = settings.model_copy(update={
        "graph_db": "neo4j",
        "graph_max_coroutines": 7,
        "neo4j_password": "test",
        "llm_api_key": "test",
        "embedder_api_key": "test",
    })
    graphiti_engine.create_graphiti(s)
    assert graphiti.call_args.kwargs["max_coroutines"] == 7


@pytest.mark.anyio
async def test_chunk_progress(monkeypatch):
    job = IngestJob(1, "g", "episodes", {}, 1, 3, "claim")
    job.persist_episode_done = AsyncMock()
    lengths = []

    async def write(request, episodes, *, on_episode_done):
        assert job.persist_episode_done.await_count == sum(lengths)
        lengths.append(len(episodes))
        for episode in episodes:
            assert episode.uuid is None
            await on_episode_done(episode, f"real-{episode.name}")

    monkeypatch.setattr(settings, "graph_bulk_chunk_size", 50)
    monkeypatch.setattr(ingest_tasks, "add_episode_bulk_resilient", write)
    episodes = [(i, {"uuid": str(i), "content": "text"}) for i in range(120)]
    await ingest_tasks._run_bulk(ingest_tasks.EpisodeWriteContext(None, job, "g", None), episodes)
    assert lengths == [50, 50, 20]
    assert [call.args for call in job.persist_episode_done.await_args_list] == [
        (str(i), f"real-ep_g_{i}") for i in range(120)
    ]


def bulk_request(error):
    graphiti = SimpleNamespace(
        add_episode_bulk=AsyncMock(side_effect=error), add_episode=AsyncMock(),
    )
    body = bulk_ingest.GraphAddBatchRequest(graph_id="g", episodes=[])
    episodes = [
        ingest_tasks._to_raw_episode("g", i, {"content": "text"}) for i in range(8)
    ]
    return bulk_ingest.BulkIngestRequest(graphiti, body, None), episodes


@pytest.mark.anyio
@pytest.mark.parametrize("error_type", [RateLimitError, asyncio.TimeoutError])
async def test_overload_never_splits(monkeypatch, error_type):
    monkeypatch.setattr(bulk_ingest, "RETRY_DELAY_SECONDS", 0)
    request, episodes = bulk_request(error_type("overloaded"))
    with pytest.raises(error_type):
        await bulk_ingest.add_episode_bulk_resilient(request, episodes)
    assert request.graphiti.add_episode_bulk.await_count == bulk_ingest.MAX_BULK_RETRIES
    request.graphiti.add_episode.assert_not_awaited()


@pytest.mark.anyio
async def test_permanent_failure_splits_once_and_reports_progress():
    request, episodes = bulk_request(ValueError("bad bulk"))
    request.graphiti.add_episode.side_effect = [None] * 4 + [ValueError("bad episode")]
    report = AsyncMock()
    with pytest.raises(ValueError, match="bad episode"):
        await bulk_ingest.add_episode_bulk_resilient(request, episodes, on_episode_done=report)
    assert [
        len(call.args[0]) for call in request.graphiti.add_episode_bulk.await_args_list
    ] == [8, 4, 4]
    assert [call.args[0] for call in report.await_args_list] == episodes[:4]


@pytest.mark.anyio
async def test_workload_admission():
    async with queue_store() as (queue, conn):
        await queue.enqueue(kind="episodes", graph_id="g", payload={}, episode_uuids=["a", "b", "c"])
        assert await queue._backlog_unlocked(conn) == 4
        with pytest.raises(QueueFullError, match="work units"):
            await queue.enqueue(kind="episodes", graph_id="g", payload={}, episode_uuids=["d"])


@pytest.mark.anyio
@pytest.mark.parametrize("status", ["pending", "running"])
async def test_exhausted_recovered_job_is_failed(monkeypatch, status):
    notify = Mock()
    fail_batch = AsyncMock()
    monkeypatch.setattr(ingest_queue, "notify_episode", notify)
    monkeypatch.setattr(zep_batches, "mark_item_failed", fail_batch)
    async with queue_store() as (queue, conn):
        await queue.enqueue(
            kind="batch_item", graph_id="g", payload={"batch_id": "b", "item_id": "i"},
            episode_uuids=["a"],
        )
        await conn.execute(
            "UPDATE ingest_jobs SET status = ?, attempts = max_attempts, not_before = ?",
            (status, ingest_queue._iso_after(60)),
        )
        assert await queue._claim() is None
        episode = await queue.lookup_episode_job("a")
        assert episode.status == "failed"
        assert episode.error
        notify.assert_called_once_with("a", ingest_queue.EpisodeOutcome("failed", episode.error))
        fail_batch.assert_awaited_once_with("b", "i", episode.error)


@pytest.mark.anyio
async def test_replaced_mutation_token_cannot_drain_or_cancel():
    async with queue_store() as (queue, conn):
        await queue.enqueue(kind="episodes", graph_id="g", payload={}, episode_uuids=["a"])
        assert await queue._try_acquire_mutation_lock("new")
        queue._mutation_token = "old"
        with pytest.raises(MutationTimeoutError):
            await queue._wait_for_ingest_drain(asyncio.get_running_loop().time() + 1, token="old")
        with pytest.raises(MutationTimeoutError):
            await queue._cancel_pending_for_graph("g", token="old")
        assert (await queue.lookup_episode_job("a")).status == "pending"


@pytest.mark.anyio
@pytest.mark.parametrize(("statuses", "expected"), [
    ([], "succeeded"),
    (["succeeded", "processing"], "processing"),
    (["succeeded", "succeeded"], "succeeded"),
    (["succeeded", "failed"], "partial"),
])
async def test_batch_finalization(statuses, expected):
    async with aiosqlite.connect(":memory:") as conn:
        conn.row_factory = aiosqlite.Row
        await conn.execute("CREATE TABLE batch_items (batch_id TEXT, status TEXT)")
        await conn.execute(
            "CREATE TABLE batch_states (batch_id TEXT, status TEXT, completed_at TEXT, updated_at TEXT)"
        )
        await conn.execute("INSERT INTO batch_states VALUES ('b', 'processing', NULL, NULL)")
        await conn.executemany("INSERT INTO batch_items VALUES ('b', ?)", [(s,) for s in statuses])
        await zep_batches._finalize_unlocked(conn, "b", now_iso())
        async with conn.execute("SELECT status FROM batch_states") as cursor:
            assert (await cursor.fetchone())["status"] == expected


@pytest.mark.anyio
async def test_forget_only_target_graph_terminal_episodes():
    async with queue_store() as (queue, conn):
        for graph, status in [
            ("g", "done"), ("g", "failed"), ("g", "cancelled"),
            ("other", "done"), ("g", "pending"), ("g", "running"),
        ]:
            uuid = f"{graph}-{status}"
            job_id = await queue.enqueue(kind="episodes", graph_id=graph, payload={}, episode_uuids=[uuid])
            await conn.execute("UPDATE ingest_jobs SET status = ? WHERE id = ?", (status, job_id))
        await queue.forget_graph_episodes("g")
        async with conn.execute("SELECT episode_uuid FROM ingest_job_episodes") as cursor:
            assert {row[0] for row in await cursor.fetchall()} == {"g-pending", "g-running", "other-done"}


@pytest.mark.anyio
async def test_session_message_cap_before_enqueue(monkeypatch):
    monkeypatch.setattr(settings, "graph_max_session_messages", 1)
    enqueue = AsyncMock()
    monkeypatch.setattr(memory, "enqueue_many_or_429", enqueue)
    db = SimpleNamespace(execute=AsyncMock(return_value=SimpleNamespace(
        fetchone=AsyncMock(return_value={"session_id": "g"}),
    )))
    body = AddMemoryRequest.model_validate({
        "messages": [{"role": "user", "content": "text"}] * 2,
    })
    with pytest.raises(HTTPException) as error:
        await memory.add_memory("g", body=body, request=None, db=db)
    assert error.value.status_code == 422
    enqueue.assert_not_awaited()


@pytest.mark.anyio
async def test_cancelled_begin_rolls_back_waiting_writer(tmp_path):
    db_path = str(tmp_path / "transaction.sqlite")
    async with (
        aiosqlite.connect(db_path, isolation_level=None) as owner,
        aiosqlite.connect(db_path, isolation_level=None) as waiter,
    ):
        loop = asyncio.get_running_loop()
        begin_started = asyncio.Event()

        def trace(statement):
            if statement == "BEGIN IMMEDIATE":
                loop.call_soon_threadsafe(begin_started.set)

        async def wait_for_write_lock():
            async with transaction(waiter):
                pytest.fail("cancelled writer entered the transaction body")

        await waiter.set_trace_callback(trace)
        async with transaction(owner):
            blocked = asyncio.create_task(wait_for_write_lock())
            await asyncio.wait_for(begin_started.wait(), timeout=2)
            blocked.cancel()
        with pytest.raises(asyncio.CancelledError):
            await blocked
        # Flush the SQLite worker thread before checking its transaction state.
        await waiter.execute("SELECT 1")
        assert not waiter.in_transaction


@pytest.mark.anyio
async def test_graph_delete_forgets_progress_after_pending_jobs_are_cancelled():
    async with queue_store() as (queue, conn):
        await queue.enqueue(kind="episodes", graph_id="g", payload={}, episode_uuids=["a"])
        await conn.execute("UPDATE ingest_job_episodes SET done = 1 WHERE episode_uuid = 'a'")
        async with queue.mutation_slot(cancel_graph="g", forget_episodes=True):
            assert (await queue.lookup_episode_job("a")).status == "done"
        assert await queue.lookup_episode_job("a") is None
