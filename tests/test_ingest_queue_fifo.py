from unittest.mock import AsyncMock, patch

import aiosqlite
import pytest

from engine.ingest_queue import EnqueueSpec, IngestQueue, MutationTimeoutError
from engine.ingest_schema import create_schema


pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
def queue_path(tmp_path):
    return str(tmp_path / "queue.db")


def make_queue(queue_path, conn):
    queue = IngestQueue(
        db_path=queue_path,
        graphiti=None,
        concurrency=2,
        poll_interval=0.2,
        max_pending=100,
        max_attempts=3,
        retry_backoff_seconds=1,
    )
    queue._conn = conn
    return queue


async def enqueue(queue, graph_id, episode):
    return await queue.enqueue(
        kind="episodes", graph_id=graph_id, payload={}, episode_uuids=[episode],
    )


async def test_deferred_head_blocks_only_its_graph(queue_path):
    async with aiosqlite.connect(queue_path, isolation_level=None) as conn:
        conn.row_factory = aiosqlite.Row
        await create_schema(conn)
        queue = make_queue(queue_path, conn)
        head = await enqueue(queue, "g", "head")
        tail = await enqueue(queue, "g", "tail")
        await conn.execute(
            "UPDATE ingest_jobs SET not_before = ? WHERE id = ?",
            ("9999-01-01T00:00:00+00:00", head),
        )
        assert await queue._claim() is None

        other = await enqueue(queue, "other", "independent")
        claim = await queue._claim()
        assert claim.id == other
        await queue._finish(claim, None)
        await queue._release_graph_lease(claim)

        await conn.execute("UPDATE ingest_jobs SET not_before = NULL WHERE id = ?", (head,))
        claim = await queue._claim()
        assert claim.id == head
        assert await queue._claim() is None
        await queue._finish(claim, None)
        await queue._release_graph_lease(claim)
        queue._active_claims.pop(head)
        assert (await queue._claim()).id == tail


async def episode_ids(conn):
    async with conn.execute("SELECT episode_uuid FROM ingest_job_episodes") as cursor:
        return {row[0] for row in await cursor.fetchall()}


async def test_forget_graph_removes_orphan_but_keeps_live_and_other_mappings(queue_path):
    async with aiosqlite.connect(queue_path, isolation_level=None) as conn:
        conn.row_factory = aiosqlite.Row
        await create_schema(conn)
        queue = make_queue(queue_path, conn)
        orphan = await enqueue(queue, "g", "orphan")
        running = await enqueue(queue, "g", "running")
        await enqueue(queue, "g", "pending")
        other = await enqueue(queue, "other", "other")
        await conn.execute("DELETE FROM ingest_jobs WHERE id IN (?, ?)", (orphan, other))
        await conn.execute("UPDATE ingest_jobs SET status = 'running' WHERE id = ?", (running,))

        await queue.forget_graph_episodes("g")

        assert await episode_ids(conn) == {"running", "pending", "other"}


async def test_graph_cancellation_checks_token_and_cleans_before_notifications(queue_path):
    async with aiosqlite.connect(queue_path, isolation_level=None) as conn:
        conn.row_factory = aiosqlite.Row
        await create_schema(conn)
        queue = make_queue(queue_path, conn)
        orphan = await enqueue(queue, "g", "orphan")
        pending = await enqueue(queue, "g", "pending")
        await conn.execute("DELETE FROM ingest_jobs WHERE id = ?", (orphan,))
        assert await queue._try_acquire_mutation_lock("original")
        await conn.execute("UPDATE ingest_locks SET owner = 'replacement'")

        with pytest.raises(MutationTimeoutError):
            await queue._cancel_pending_for_graph("g", token="original", forget_episodes=True)
        assert not conn.in_transaction
        assert await episode_ids(conn) == {"orphan", "pending"}
        assert (await queue.stats())["pending"] == 1

        async def check_committed(_items):
            async with aiosqlite.connect(queue_path) as reader:
                assert await episode_ids(reader) == set()
                async with reader.execute(
                    "SELECT status FROM ingest_jobs WHERE id = ?", (pending,),
                ) as cursor:
                    assert (await cursor.fetchone())[0] == "cancelled"

        notification = AsyncMock(side_effect=check_committed)
        await queue._release_mutation_lock("replacement")
        with patch.object(queue, "_cancel_batch_items", notification):
            async with queue.mutation_slot(cancel_graph="g", forget_episodes=True):
                assert await episode_ids(conn) == {"orphan", "pending"}
        notification.assert_awaited_once()


async def test_schema_backfills_existing_mappings_with_parent_jobs(queue_path):
    async with aiosqlite.connect(queue_path, isolation_level=None) as conn:
        conn.row_factory = aiosqlite.Row
        await conn.execute(
            "CREATE TABLE ingest_job_episodes (episode_uuid TEXT PRIMARY KEY, "
            "job_id INTEGER NOT NULL, created_at TEXT NOT NULL)"
        )
        await create_schema(conn)
        queue = make_queue(queue_path, conn)
        await enqueue(queue, "g", "known")
        await enqueue(queue, "g", "already-mapped")
        await conn.execute(
            "UPDATE ingest_job_episodes SET graph_id = ? WHERE episode_uuid = ?",
            ("preserved", "already-mapped"),
        )
        await conn.execute(
            "UPDATE ingest_job_episodes SET graph_id = NULL WHERE episode_uuid = ?",
            ("known",),
        )
        await conn.execute(
            "INSERT INTO ingest_job_episodes (episode_uuid, job_id, created_at) "
            "VALUES ('missing-parent', -1, '')"
        )

        changes_before = conn.total_changes
        await create_schema(conn)
        assert conn.total_changes == changes_before + 1

        changes_after_backfill = conn.total_changes
        await create_schema(conn)
        await create_schema(conn)
        assert conn.total_changes == changes_after_backfill

        async with conn.execute(
            "SELECT episode_uuid, graph_id FROM ingest_job_episodes"
        ) as cursor:
            assert dict(await cursor.fetchall()) == {
                "known": "g",
                "missing-parent": None,
                "already-mapped": "preserved",
            }


@pytest.mark.parametrize("episode_groups", [[["x", "x"]], [["x", "y"], ["x"]]])
async def test_enqueue_many_rejects_duplicate_placeholders(queue_path, episode_groups):
    async with aiosqlite.connect(queue_path, isolation_level=None) as conn:
        conn.row_factory = aiosqlite.Row
        await create_schema(conn)
        queue = make_queue(queue_path, conn)
        jobs = [
            EnqueueSpec(kind="episodes", graph_id="g", payload={}, episode_uuids=group)
            for group in episode_groups
        ]

        with pytest.raises(ValueError, match="x"):
            await queue.enqueue_many(jobs)

        assert (await queue.stats())["pending"] == 0
        assert await episode_ids(conn) == set()
