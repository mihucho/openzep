"""Regression tests for the fifth-round ingestion-queue review (P0/P1).

Each test pins one stated failure mode: crash windows around batches, cancelled
episodes leaving work stuck, timeouts bypassing cleanup, destructive operations
racing queued work, lost progress rows, process-wide concurrency, SQLite variable
limits, and mutation locking.
"""

import asyncio
import json
import os
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

os.environ.setdefault("LLM_API_KEY", "test-key")
os.environ.setdefault("LLM_BASE_URL", "http://localhost:11111/v1")
os.environ.setdefault("LLM_MODEL", "test-model")

import aiosqlite

from engine import ingest_tasks, zep_batches
from engine.ingest_queue import (
    STATUS_CANCELLED,
    STATUS_DONE,
    STATUS_PENDING,
    MutationTimeoutError,
    IngestQueue,
)
from engine.zep_batches import (
    BATCH_PARTIAL,
    BATCH_SUCCEEDED,
    ITEM_CANCELLED,
    ITEM_FAILED,
    ITEM_SUCCEEDED,
)
from engine.time_utils import now_iso
from routers import graph as graph_router


async def _wait_idle(queue: IngestQueue, timeout: float = 5.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        stats = await queue.stats()
        if stats["pending"] == 0 and stats["running"] == 0:
            return
        await asyncio.sleep(0.02)
    raise AssertionError(f"ingest queue never went idle: {await queue.stats()}")


async def _wait_for(predicate, timeout: float = 5.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition was not met before the timeout")


class _Base(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        self._tmp.close()
        self.db_path = self._tmp.name
        self._original_handlers = dict(ingest_tasks.HANDLERS)
        ingest_tasks.HANDLERS.clear()
        ingest_tasks.HANDLERS.update(self._original_handlers)
        self.queues: list[IngestQueue] = []
        await zep_batches.init_store(self.db_path)

    async def asyncTearDown(self):
        for queue in self.queues:
            await queue.stop(grace_seconds=0)
        ingest_tasks.HANDLERS.clear()
        ingest_tasks.HANDLERS.update(self._original_handlers)
        await zep_batches.close_store()
        await asyncio.sleep(0)
        os.unlink(self.db_path)

    def _queue(self, **kwargs) -> IngestQueue:
        options = {
            "db_path": self.db_path,
            "graphiti": SimpleNamespace(),
            "concurrency": 1,
            "poll_interval": 0.01,
            "max_pending": 100,
            "max_attempts": 1,
            "retry_backoff_seconds": 0.0,
        }
        options.update(kwargs)
        queue = IngestQueue(**options)
        self.queues.append(queue)
        return queue

    async def _batch_with_item(self, *, processing: bool = True):
        batch = await zep_batches.create_batch()
        created = await zep_batches.add_items(
            batch.batch_id,
            [{"type": "graph_episode", "graph_id": "graph-1", "data": "hello"}],
        )
        if processing:
            await zep_batches.mark_batch_processing(batch.batch_id)
            await zep_batches.mark_item_processing(
                batch.batch_id, created[0]["item_id"]
            )
        return batch.batch_id, created[0]["item_id"], created[0]["episode_uuid"]

    async def _record(self, batch_id: str) -> zep_batches.BatchItemRecord:
        records = await zep_batches.get_items(batch_id)
        return records[0]

    async def _insert_raw(self, sql: str, params: tuple) -> None:
        conn = await aiosqlite.connect(self.db_path, isolation_level=None)
        try:
            # Match the runtime's busy handling: the queue's heartbeat and
            # workers may hold the write lock while this helper runs.
            await conn.execute("PRAGMA busy_timeout=5000")
            await conn.execute(sql, params)
        finally:
            await conn.close()


class BatchRecoveryTests(_Base):
    async def test_empty_batch_is_finalised_immediately(self):
        batch = await zep_batches.create_batch()

        state = await zep_batches.mark_batch_processing(batch.batch_id)

        self.assertEqual(state.status, BATCH_SUCCEEDED)
        self.assertIsNotNone(state.completed_at)
        # A terminal batch is deletable, unlike the old stuck "processing" one.
        self.assertTrue(await zep_batches.delete_batch(batch.batch_id))

    async def test_process_crash_window_is_recovered_and_reenqueued(self):
        """Item marked processing without a job must be re-enqueued at startup."""
        batch_id, item_id, placeholder = await self._batch_with_item()
        record = await self._record(batch_id)
        queue = self._queue()
        ingest_tasks.HANDLERS["batch_item"] = ingest_tasks.run_batch_item
        await queue.start()

        with patch.object(
            ingest_tasks,
            "add_single_episode",
            new=AsyncMock(return_value=("real-ep", "name")),
        ) as add_episode, patch.object(ingest_tasks, "get_ontology", return_value=None):
            resumed = await zep_batches.resume_orphaned_items(
                queue.enqueue, kind="batch_item"
            )
            self.assertEqual(resumed, 1)
            await _wait_idle(queue)

        add_episode.assert_awaited_once()
        detail = await zep_batches.get_item(batch_id, item_id)
        self.assertEqual(detail["status"], ITEM_SUCCEEDED)
        self.assertEqual(detail["result_uuid"], "real-ep")
        self.assertEqual(detail["episode_uuid"], placeholder)
        self.assertEqual((await zep_batches.get_batch(batch_id)).status, BATCH_SUCCEEDED)

    async def test_orphaned_item_with_cancelled_episode_is_terminalised(self):
        batch_id, item_id, placeholder = await self._batch_with_item()
        # The queue owns the progress tables; start (and idle) it first.
        queue = self._queue()
        await queue.start()
        # Simulate a cancelled episode whose job is already gone.
        await self._insert_raw(
            "INSERT INTO ingest_job_episodes "
            "(episode_uuid, job_id, done, cancelled, result_uuid, created_at) "
            "VALUES (?, 0, 0, 1, NULL, ?)",
            (placeholder, now_iso()),
        )

        resumed = await zep_batches.resume_orphaned_items(
            AsyncMock(), kind="batch_item"
        )

        self.assertEqual(resumed, 0)
        detail = await zep_batches.get_item(batch_id, item_id)
        self.assertEqual(detail["status"], ITEM_CANCELLED)
        self.assertEqual((await zep_batches.get_batch(batch_id)).status, BATCH_PARTIAL)
        # The batch converged and can be deleted instead of blocking with 409.
        self.assertTrue(await zep_batches.delete_batch(batch_id))


class CancelledBatchItemTests(_Base):
    async def test_delete_written_episode_from_a_recovered_queued_item(self):
        batch_id, item_id, _ = await self._batch_with_item()
        await zep_batches.reset_item_to_queued(batch_id, item_id)

        self.assertTrue(await zep_batches.mark_item_deleted(batch_id, item_id))
        detail = await zep_batches.get_item(batch_id, item_id)
        self.assertEqual(detail["status"], ITEM_CANCELLED)
        self.assertEqual((await zep_batches.get_batch(batch_id)).status, BATCH_PARTIAL)

    async def test_delete_written_episode_while_batch_item_is_waiting_for_retry(self):
        batch_id, item_id, placeholder = await self._batch_with_item()
        queue = self._queue()
        await queue.start()
        await self._insert_raw(
            "INSERT INTO ingest_jobs (id, graph_id, kind, payload, status, "
            "max_attempts, episode_uuids, created_at, not_before) "
            "VALUES (1, 'graph-1', 'batch_item', ?, 'pending', 2, ?, ?, ?)",
            (
                json.dumps({"batch_id": batch_id, "item_id": item_id}),
                json.dumps([placeholder]),
                now_iso(),
                "9999-01-01",
            ),
        )
        await self._insert_raw(
            "INSERT INTO ingest_job_episodes (episode_uuid, job_id, done, "
            "cancelled, result_uuid, created_at) VALUES (?, 1, 1, 0, 'real-ep', ?)",
            (placeholder, now_iso()),
        )
        graphiti = SimpleNamespace(remove_episode=AsyncMock())
        request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(graphiti=graphiti)))
        with patch("engine.ingest_queue._queue", queue):
            await graph_router.delete_episode_by_uuid_route(placeholder, request)
        self.assertEqual((await zep_batches.get_item(batch_id, item_id))["status"], ITEM_CANCELLED)
        self.assertEqual((await zep_batches.get_batch(batch_id)).status, BATCH_PARTIAL)
        await self._insert_raw("UPDATE ingest_jobs SET not_before = ? WHERE id = 1", (now_iso(),))
        await _wait_idle(queue)
        self.assertEqual((await zep_batches.get_batch(batch_id)).status, BATCH_PARTIAL)

    async def test_cancelling_a_batch_item_job_finalises_the_item(self):
        batch_id, item_id, placeholder = await self._batch_with_item()
        record = await self._record(batch_id)

        blocker_started = asyncio.Event()
        release = asyncio.Event()

        async def blocker(graphiti, job):
            blocker_started.set()
            await release.wait()

        ingest_tasks.HANDLERS["blocker"] = blocker
        ingest_tasks.HANDLERS["batch_item"] = ingest_tasks.run_batch_item
        queue = self._queue()
        await queue.start()
        await queue.enqueue(kind="blocker", graph_id="blocker", payload={})
        await asyncio.wait_for(blocker_started.wait(), timeout=2)

        await queue.enqueue(
            kind="batch_item",
            graph_id="graph-1",
            payload=zep_batches.job_payload(batch_id, record),
            episode_uuids=[placeholder],
        )
        result = await queue.cancel_episode(placeholder)
        self.assertTrue(result["cancelled"])
        self.assertEqual(result["status"], STATUS_CANCELLED)

        detail = await zep_batches.get_item(batch_id, item_id)
        self.assertEqual(detail["status"], ITEM_CANCELLED)
        self.assertEqual((await zep_batches.get_batch(batch_id)).status, BATCH_PARTIAL)

        release.set()
        await _wait_idle(queue)
        # A cancelled job is never claimed, so no graph write ran.
        self.assertEqual((await zep_batches.get_item(batch_id, item_id))["status"], ITEM_CANCELLED)

    async def test_handler_does_not_write_when_the_item_is_terminal(self):
        batch_id, item_id, placeholder = await self._batch_with_item()
        await zep_batches.mark_item_cancelled(batch_id, item_id)
        job = SimpleNamespace(
            graph_id="graph-1",
            payload=zep_batches.job_payload(
                batch_id, await self._record(batch_id)
            ),
            cancelled_episode_uuids={placeholder},
            completed_episode_uuids=set(),
            completed_episode_results={},
            will_retry=lambda exc: False,
            ensure_claim=AsyncMock(),
            mark_episode_done=AsyncMock(),
        )

        with patch.object(
            ingest_tasks, "add_single_episode", new=AsyncMock()
        ) as add_episode:
            result = await ingest_tasks.run_batch_item(SimpleNamespace(), job)

        self.assertIsNone(result)
        add_episode.assert_not_awaited()


class SessionMemoryCancelTests(_Base):
    async def test_cancelled_messages_are_skipped(self):
        written: list[str] = []

        async def fake_add(graphiti, session_id, message):
            written.append(message["content"])

        job = SimpleNamespace(
            payload={
                "session_id": "s1",
                "messages": [
                    {"role": "user", "content": "one"},
                    {"role": "user", "content": "two"},
                ],
                "episode_uuids": ["m-1", "m-2"],
            },
            completed_episode_uuids=set(),
            cancelled_episode_uuids={"m-1"},
            ensure_claim=AsyncMock(),
            mark_episode_done=AsyncMock(),
        )

        with patch.object(ingest_tasks, "add_message_to_graph", new=fake_add):
            result = await ingest_tasks.run_session_memory(SimpleNamespace(), job)

        self.assertIsNone(result)
        self.assertEqual(written, ["two"])
        job.mark_episode_done.assert_awaited_once_with("m-2")


class HandlerTimeoutTests(_Base):
    async def test_timeout_finalises_the_batch_item(self):
        batch_id, item_id, placeholder = await self._batch_with_item()
        record = await self._record(batch_id)
        never = asyncio.Event()

        async def hung(graphiti, job):
            await never.wait()

        ingest_tasks.HANDLERS["batch_item"] = hung
        queue = self._queue(
            job_timeout_seconds=0.05,
            retryable=lambda exc: True,
        )
        await queue.start()
        await queue.enqueue(
            kind="batch_item",
            graph_id="graph-1",
            payload=zep_batches.job_payload(batch_id, record),
            episode_uuids=[placeholder],
        )
        await _wait_idle(queue)

        detail = await zep_batches.get_item(batch_id, item_id)
        self.assertEqual(detail["status"], ITEM_FAILED)
        self.assertIn("TimeoutError", detail["error"]["message"])
        self.assertEqual((await zep_batches.get_batch(batch_id)).status, BATCH_PARTIAL)


class MutationGraphCancelTests(_Base):
    async def test_mutation_cancels_pending_jobs_of_the_graph(self):
        calls: list[str] = []
        blocker_started = asyncio.Event()
        release = asyncio.Event()

        async def handler(graphiti, job):
            calls.append(job.graph_id)
            if job.graph_id == "blocker":
                blocker_started.set()
                await release.wait()

        ingest_tasks.HANDLERS["episodes"] = handler
        queue = self._queue()
        await queue.start()
        await queue.enqueue(kind="episodes", graph_id="blocker", payload={})
        await asyncio.wait_for(blocker_started.wait(), timeout=2)

        await queue.enqueue(
            kind="episodes",
            graph_id="g1",
            payload={"graph_id": "g1", "mode": "single", "episodes": []},
            episode_uuids=["ep-1"],
        )
        self.assertEqual((await queue.lookup_episode_job("ep-1")).status, STATUS_PENDING)

        entered = asyncio.Event()

        async def mutation():
            async with queue.mutation_slot(cancel_graph="g1"):
                entered.set()

        task = asyncio.create_task(mutation())
        await asyncio.sleep(0.05)
        self.assertFalse(entered.is_set())

        release.set()
        await asyncio.wait_for(entered.wait(), timeout=2)
        await task

        # The pending job was cancelled while the destructive operation held the
        # lock, so it can never write after a graph delete.
        self.assertEqual((await queue.lookup_episode_job("ep-1")).status, STATUS_CANCELLED)
        self.assertNotIn("g1", calls)
        await _wait_idle(queue)

    async def test_mutation_body_timeout_fails_loudly(self):
        queue = self._queue(drain_timeout_seconds=0.05)
        await queue.start()

        with self.assertRaises(MutationTimeoutError):
            async with queue.mutation_slot():
                await asyncio.sleep(0.3)

    async def test_lost_mutation_lock_fails_instead_of_reporting_success(self):
        queue = self._queue(drain_timeout_seconds=1.0)
        await queue.start()

        with self.assertRaises(MutationTimeoutError):
            async with queue.mutation_slot():
                await self._insert_raw(
                    "DELETE FROM ingest_locks WHERE name = 'mutation'", ()
                )


class ProgressRecoveryTests(_Base):
    async def test_missing_progress_row_is_reinserted_not_treated_as_lost_claim(self):
        blocker_started = asyncio.Event()
        release = asyncio.Event()

        async def blocker(graphiti, job):
            blocker_started.set()
            await release.wait()

        async def writer(graphiti, job):
            await job.mark_episode_done("ep-1", "real-1")
            return "real-1"

        ingest_tasks.HANDLERS["blocker"] = blocker
        ingest_tasks.HANDLERS["episodes"] = writer
        queue = self._queue()
        await queue.start()
        await queue.enqueue(kind="blocker", graph_id="blocker", payload={})
        await asyncio.wait_for(blocker_started.wait(), timeout=2)
        await queue.enqueue(
            kind="episodes",
            graph_id="g1",
            payload={},
            episode_uuids=["ep-1"],
        )
        # Drop the progress row while the job is still pending.
        await self._insert_raw(
            "DELETE FROM ingest_job_episodes WHERE episode_uuid = 'ep-1'", ()
        )

        release.set()
        await _wait_idle(queue)

        self.assertEqual((await queue.lookup_episode_job("ep-1")).status, STATUS_DONE)
        conn = await aiosqlite.connect(self.db_path)
        conn.row_factory = aiosqlite.Row
        try:
            row = await (
                await conn.execute(
                    "SELECT done, result_uuid FROM ingest_job_episodes "
                    "WHERE episode_uuid = 'ep-1'"
                )
            ).fetchone()
        finally:
            await conn.close()
        self.assertEqual(row["done"], 1)
        self.assertEqual(row["result_uuid"], "real-1")

    async def test_own_running_job_without_a_worker_is_parked(self):
        queue = self._queue()
        await queue.start()
        queue._running = False
        await asyncio.sleep(0.05)

        await self._insert_raw(
            "INSERT INTO ingest_jobs "
            "(graph_id, kind, payload, status, attempts, max_attempts, "
            "episode_uuids, not_before, created_at, claimed_by, claim_token, "
            "lease_expires_at) "
            "VALUES ('orphan', 'episodes', '{}', 'running', 1, 2, '[]', ?, ?, ?, ?, ?)",
            (
                "2999-01-01T00:00:00+00:00",
                now_iso(),
                queue.owner_id,
                "stale-token",
                "2999-01-01T00:00:00+00:00",
            ),
        )
        await queue.enqueue(kind="episodes", graph_id="g1", payload={})

        claimed = await queue._claim()
        self.assertIsNotNone(claimed)
        self.assertEqual(claimed.graph_id, "g1")

        conn = await aiosqlite.connect(self.db_path)
        conn.row_factory = aiosqlite.Row
        try:
            row = await (
                await conn.execute(
                    "SELECT status, claimed_by FROM ingest_jobs WHERE graph_id = 'orphan'"
                )
            ).fetchone()
        finally:
            await conn.close()
        self.assertEqual(row["status"], STATUS_PENDING)
        self.assertIsNone(row["claimed_by"])


class ConcurrencyBudgetTests(_Base):
    async def test_configured_concurrency_is_global_across_processes(self):
        calls: list[str] = []
        release = asyncio.Event()

        async def handler(graphiti, job):
            calls.append(job.graph_id)
            if job.graph_id == "g1":
                await release.wait()

        ingest_tasks.HANDLERS["episodes"] = handler
        first = self._queue(concurrency=1)
        await first.start()
        await first.enqueue(kind="episodes", graph_id="g1", payload={})
        await _wait_for(lambda: calls == ["g1"])

        second = self._queue(concurrency=1)
        await second.start()
        await second.enqueue(kind="episodes", graph_id="g2", payload={})
        await asyncio.sleep(0.2)

        # The configured budget is 1 job total, not 1 per process: the second
        # process has a free worker but must leave g2 pending.
        self.assertEqual(calls, ["g1"])
        self.assertEqual(second.in_flight, 0)
        self.assertEqual((await second.stats())["pending"], 1)

        release.set()
        await _wait_idle(first)
        await _wait_idle(second)
        self.assertEqual(calls, ["g1", "g2"])

    async def test_large_graph_batch_does_not_hit_the_variable_limit(self):
        """33000 placeholder uuids exceed SQLite's bind-variable limit."""
        never = asyncio.Event()

        async def hung(graphiti, job):
            await never.wait()

        ingest_tasks.HANDLERS["episodes"] = hung
        queue = self._queue(concurrency=1)
        await queue.start()

        uuids = [f"ep-{index}" for index in range(33_000)]
        await self._insert_raw(
            "INSERT INTO ingest_jobs "
            "(graph_id, kind, payload, status, attempts, max_attempts, "
            "episode_uuids, created_at) "
            "VALUES ('g1', 'episodes', '{}', 'pending', 0, 1, ?, ?)",
            (json.dumps(uuids), now_iso()),
        )
        await _wait_for(lambda: queue.in_flight == 1)

        await queue.stop(grace_seconds=0)
        self.queues.remove(queue)
        never.set()


if __name__ == "__main__":
    unittest.main()
