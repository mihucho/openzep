"""Regression tests for the fourth-round review findings (P0/P1).

Each test targets one stated failure mode: lost leases still writing, unbounded
handlers/drains, cancel/claim races, batch-item state loss, conditional batch
transitions, and idempotent batch submission.
"""

import asyncio
import os
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

os.environ.setdefault("LLM_API_KEY", "test-key")
os.environ.setdefault("LLM_BASE_URL", "http://localhost:11111/v1")
os.environ.setdefault("LLM_MODEL", "test-model")

import aiosqlite
from fastapi import HTTPException

from engine import ingest_tasks, zep_batches
from engine.ingest_queue import (
    STATUS_DONE,
    STATUS_PENDING,
    STATUS_RUNNING,
    EpisodeJobStatus,
    IngestQueue,
    MutationTimeoutError,
)
from engine.zep_batches import (
    BATCH_PARTIAL,
    BATCH_SUCCEEDED,
    ITEM_FAILED,
    ITEM_SUCCEEDED,
    BatchNotDeletableError,
    BatchNotEditableError,
    BatchNotFoundError,
)
from models.graph import BatchItemsRequest
from routers import graph as graph_router
from routers.batches import batch_delete, batch_process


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


class QueueLeaseTimeoutTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        self._tmp.close()
        self.db_path = self._tmp.name
        self._original_handlers = dict(ingest_tasks.HANDLERS)
        ingest_tasks.HANDLERS.clear()
        ingest_tasks.HANDLERS.update(self._original_handlers)
        self.queues: list[IngestQueue] = []

    async def asyncTearDown(self):
        for queue in self.queues:
            await queue.stop(grace_seconds=0)
        ingest_tasks.HANDLERS.clear()
        ingest_tasks.HANDLERS.update(self._original_handlers)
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

    async def _steal_claim(self) -> None:
        conn = await aiosqlite.connect(self.db_path, isolation_level=None)
        try:
            await conn.execute(
                "UPDATE ingest_jobs SET claimed_by = 'other-owner', "
                "claim_token = 'other-token'"
            )
        finally:
            await conn.close()

    async def test_progress_write_after_claim_loss_raises_and_stops_writes(self):
        calls: list[str] = []

        async def fake_add(graphiti, **kwargs):
            calls.append(kwargs["data"])
            if len(calls) == 1:
                # Another process reclaimed the job between our two writes.
                await self._steal_claim()
            return (f"real-{kwargs['data']}", "name")

        ingest_tasks.HANDLERS["episodes"] = ingest_tasks.run_episodes
        queue = self._queue()
        await queue.start()
        payload = {
            "graph_id": "g1",
            "mode": "single",
            "episodes": [
                {"uuid": "ep-1", "content": "one", "source": "text"},
                {"uuid": "ep-2", "content": "two", "source": "text"},
            ],
        }
        with patch.object(ingest_tasks, "add_single_episode", new=fake_add), patch.object(
            ingest_tasks, "get_ontology", return_value=None
        ):
            await queue.enqueue(
                kind="episodes",
                graph_id="g1",
                payload=payload,
                episode_uuids=["ep-1", "ep-2"],
            )
            await _wait_for(lambda: len(calls) == 1)
            await asyncio.sleep(0.1)

        # The progress write raised ClaimLost, so the handler stopped before the
        # second graph write. Nothing was recorded for ep-1 either.
        self.assertEqual(calls, ["one"])
        self.assertEqual((await queue.lookup_episode_job("ep-1")).status, STATUS_RUNNING)
        self.assertEqual((await queue.lookup_episode_job("ep-2")).status, STATUS_RUNNING)
        self.assertEqual((await queue.stats())["running"], 1)

    async def test_handler_timeout_is_recorded_as_a_retryable_failure(self):
        never = asyncio.Event()

        async def hung(graphiti, job):
            await never.wait()

        ingest_tasks.HANDLERS["episodes"] = hung
        queue = self._queue(
            job_timeout_seconds=0.05,
            retryable=lambda exc: isinstance(exc, TimeoutError),
        )
        await queue.start()
        await queue.enqueue(kind="episodes", graph_id="g1", payload={})
        await _wait_idle(queue)

        self.assertEqual((await queue.stats())["failed"], 1)
        conn = await aiosqlite.connect(self.db_path)
        conn.row_factory = aiosqlite.Row
        try:
            row = await (
                await conn.execute("SELECT last_error FROM ingest_jobs WHERE id = 1")
            ).fetchone()
        finally:
            await conn.close()
        self.assertIn("TimeoutError", row["last_error"])

    async def test_mutation_drain_is_bounded_and_fails_loudly(self):
        started = asyncio.Event()
        release = asyncio.Event()

        async def blocking(graphiti, job):
            started.set()
            await release.wait()

        ingest_tasks.HANDLERS["episodes"] = blocking
        queue = self._queue(drain_timeout_seconds=0.05)
        await queue.start()
        await queue.enqueue(kind="episodes", graph_id="g1", payload={})
        await asyncio.wait_for(started.wait(), timeout=2)

        with self.assertRaises(MutationTimeoutError):
            async with queue.mutation_slot():
                self.fail("mutation_slot must not be entered while ingest runs")

        release.set()
        await _wait_idle(queue)

    async def test_heartbeat_does_not_renew_a_replaced_claim(self):
        started = asyncio.Event()
        release = asyncio.Event()

        async def blocking(graphiti, job):
            started.set()
            await release.wait()

        ingest_tasks.HANDLERS["episodes"] = blocking
        with patch("engine.ingest_queue.JOB_LEASE_SECONDS", new=1.0), patch(
            "engine.ingest_queue.LEASE_RENEW_INTERVAL_SECONDS", new=0.05
        ):
            queue = self._queue()
            await queue.start()
            await queue.enqueue(kind="episodes", graph_id="g1", payload={})
            await asyncio.wait_for(started.wait(), timeout=2)

            await self._steal_claim()
            lease_before = await self._job_lease()
            loop = asyncio.get_running_loop()
            deadline = loop.time() + 0.5
            while loop.time() < deadline:
                self.assertEqual(await self._job_lease(), lease_before)
                await asyncio.sleep(0.02)
            self.assertEqual(await self._job_lease(), lease_before)
            self.assertFalse(queue._active_claims, "heartbeat did not observe the replaced claim")

            release.set()

    async def _job_lease(self) -> str:
        conn = await aiosqlite.connect(self.db_path)
        conn.row_factory = aiosqlite.Row
        try:
            row = await (
                await conn.execute("SELECT lease_expires_at FROM ingest_jobs WHERE id = 1")
            ).fetchone()
        finally:
            await conn.close()
        return row["lease_expires_at"]

    async def test_cancelled_pending_job_is_never_claimed(self):
        calls: list[int] = []
        gate = asyncio.Event()
        started = asyncio.Event()

        async def blocker(graphiti, job):
            started.set()
            await gate.wait()

        async def handler(graphiti, job):
            calls.append(job.id)

        ingest_tasks.HANDLERS["blocker"] = blocker
        ingest_tasks.HANDLERS["episodes"] = handler
        queue = self._queue()
        await queue.start()
        await queue.enqueue(kind="blocker", graph_id="blocker", payload={})
        await asyncio.wait_for(started.wait(), timeout=2)

        await queue.enqueue(
            kind="episodes", graph_id="g1", payload={}, episode_uuids=["ep-1", "ep-2"]
        )
        result = await queue.cancel_episode("ep-1")
        self.assertTrue(result["cancelled"])
        self.assertEqual(result["status"], STATUS_PENDING)
        # Repeating the cancel is idempotent, not a bogus "already started".
        self.assertTrue((await queue.cancel_episode("ep-1"))["cancelled"])
        self.assertEqual((await queue.cancel_episode("ep-2"))["status"], "cancelled")

        gate.set()
        await _wait_idle(queue)
        self.assertEqual(calls, [])

    async def test_reenqueue_does_not_reset_episode_progress(self):
        async def handler(graphiti, job):
            await job.mark_episode_done("ep-1", "real-ep")
            return "real-ep"

        ingest_tasks.HANDLERS["episodes"] = handler
        queue = self._queue()
        await queue.start()
        await queue.enqueue(
            kind="episodes", graph_id="g1", payload={}, episode_uuids=["ep-1"]
        )
        await _wait_idle(queue)

        # A rolled-back 429 retry reuses the same placeholder uuid.
        await queue.enqueue(
            kind="episodes", graph_id="g1", payload={}, episode_uuids=["ep-1"]
        )
        await _wait_idle(queue)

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
        self.assertEqual(row["result_uuid"], "real-ep")


class BatchTransitionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        self._tmp.close()
        self.db_path = self._tmp.name
        await zep_batches.init_store(self.db_path)

    async def asyncTearDown(self):
        await zep_batches.close_store()
        await asyncio.sleep(0)
        os.unlink(self.db_path)

    async def _draft_with_item(self) -> tuple[str, str]:
        batch = await zep_batches.create_batch()
        created = await zep_batches.add_items(
            batch.batch_id,
            [{"type": "graph_episode", "graph_id": "g1", "data": "hello"}],
        )
        return batch.batch_id, created[0]["item_id"]

    async def test_mark_item_processing_never_overwrites_succeeded(self):
        batch_id, item_id = await self._draft_with_item()
        await zep_batches.mark_item_processing(batch_id, item_id)
        await zep_batches.mark_item_succeeded(batch_id, item_id, "real-ep")

        self.assertFalse(await zep_batches.mark_item_processing(batch_id, item_id))
        self.assertFalse(
            await zep_batches.mark_item_failed(batch_id, item_id, "late failure")
        )
        detail = await zep_batches.get_item(batch_id, item_id)
        self.assertEqual(detail["status"], ITEM_SUCCEEDED)
        self.assertEqual(detail["result_uuid"], "real-ep")
        self.assertIsNone(detail["error"])

    async def test_add_items_requires_a_draft_inside_the_transaction(self):
        batch = await zep_batches.create_batch()
        await zep_batches.mark_batch_processing(batch.batch_id)

        with self.assertRaises(BatchNotEditableError):
            await zep_batches.add_items(
                batch.batch_id,
                [{"type": "graph_episode", "graph_id": "g1", "data": "x"}],
            )
        with self.assertRaises(BatchNotFoundError):
            await zep_batches.add_items(
                "missing", [{"type": "graph_episode", "graph_id": "g1", "data": "x"}]
            )

    async def test_delete_batch_cascades_items_and_rejects_processing(self):
        batch_id, item_id = await self._draft_with_item()
        self.assertTrue(await zep_batches.delete_batch(batch_id))
        self.assertIsNone(await zep_batches.get_batch(batch_id))
        self.assertIsNone(await zep_batches.get_item(batch_id, item_id))

        processing_id, _ = await self._draft_with_item()
        await zep_batches.mark_batch_processing(processing_id)
        with self.assertRaises(BatchNotDeletableError):
            await zep_batches.delete_batch(processing_id)
        with self.assertRaises(BatchNotFoundError):
            await zep_batches.delete_batch("missing")

    async def test_terminal_batch_is_deletable_and_route_maps_statuses(self):
        batch_id, item_id = await self._draft_with_item()
        await zep_batches.mark_batch_processing(batch_id)
        await zep_batches.mark_item_processing(batch_id, item_id)
        await zep_batches.mark_item_failed(batch_id, item_id, "boom")
        self.assertEqual(
            (await zep_batches.get_batch(batch_id)).status, BATCH_PARTIAL
        )

        self.assertEqual(await batch_delete(batch_id), {"success": True})
        self.assertIsNone(await zep_batches.get_batch(batch_id))

        with self.assertRaises(HTTPException) as missing:
            await batch_delete("missing")
        self.assertEqual(missing.exception.status_code, 404)

        processing_id, _ = await self._draft_with_item()
        await zep_batches.mark_batch_processing(processing_id)
        with self.assertRaises(HTTPException) as conflict:
            await batch_delete(processing_id)
        self.assertEqual(conflict.exception.status_code, 409)

    async def test_succeeded_batch_is_reachable_after_all_items_succeed(self):
        batch_id, item_id = await self._draft_with_item()
        await zep_batches.mark_batch_processing(batch_id)
        await zep_batches.mark_item_processing(batch_id, item_id)
        await zep_batches.mark_item_succeeded(batch_id, item_id, "real-ep")
        self.assertEqual((await zep_batches.get_batch(batch_id)).status, BATCH_SUCCEEDED)

    async def test_batch_process_does_not_reenqueue_claimed_items(self):
        batch = await zep_batches.create_batch()
        created = await zep_batches.add_items(
            batch.batch_id,
            [
                {"type": "graph_episode", "graph_id": "g1", "data": "first"},
                {"type": "graph_episode", "graph_id": "g1", "data": "second"},
            ],
        )
        calls: list[dict] = []

        async def enqueue(**kwargs):
            calls.append(kwargs)
            return len(calls)

        with patch("routers.queue_http.enqueue_job", new=enqueue):
            first = await batch_process(batch.batch_id)
            second = await batch_process(batch.batch_id)

        self.assertEqual(first["status"], "processing")
        self.assertEqual(second["status"], "processing")
        self.assertEqual(len(calls), 2)
        self.assertEqual(
            [call["episode_uuids"][0] for call in calls],
            [created[0]["episode_uuid"], created[1]["episode_uuid"]],
        )

    async def test_batch_process_rolls_back_item_when_enqueue_is_rejected(self):
        from engine.ingest_queue import QueueFullError

        batch = await zep_batches.create_batch()
        created = await zep_batches.add_items(
            batch.batch_id,
            [{"type": "graph_episode", "graph_id": "g1", "data": "first"}],
        )

        async def full(**kwargs):
            raise QueueFullError("full")

        with patch("routers.queue_http.enqueue_job", new=full):
            with self.assertRaises(HTTPException) as caught:
                await batch_process(batch.batch_id)

        self.assertEqual(caught.exception.status_code, 429)
        detail = await zep_batches.get_item(batch.batch_id, created[0]["item_id"])
        self.assertEqual(detail["status"], "queued")

    async def test_batch_items_request_only_rejects_non_string_content(self):
        with self.assertRaises(Exception):
            BatchItemsRequest(items=[{"type": "graph_episode", "data": 42}])
        with self.assertRaises(Exception):
            BatchItemsRequest(items=[{"content": {"nested": True}}])

        # The item type is handled by the queue/handler, not the request model,
        # so an unknown or missing type is not rejected here.
        request = BatchItemsRequest(
            items=[{"type": "unsupported", "data": "x"}, {"data": "y"}]
        )
        self.assertEqual(len(request.items), 2)


class BatchItemHandlerFailureTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        self._tmp.close()
        self.db_path = self._tmp.name
        await zep_batches.init_store(self.db_path)

    async def asyncTearDown(self):
        await zep_batches.close_store()
        await asyncio.sleep(0)
        os.unlink(self.db_path)

    async def _batch_with_item(self) -> tuple[str, str]:
        batch = await zep_batches.create_batch()
        created = await zep_batches.add_items(
            batch.batch_id,
            [{"type": "graph_episode", "graph_id": "g1", "data": "hello"}],
        )
        await zep_batches.mark_batch_processing(batch.batch_id)
        await zep_batches.mark_item_processing(batch.batch_id, created[0]["item_id"])
        return batch.batch_id, created[0]["item_id"]

    def _job(self, batch_id: str, item_id: str) -> SimpleNamespace:
        return SimpleNamespace(
            graph_id="g1",
            payload={
                "batch_id": batch_id,
                "item_id": item_id,
                "graph_id": "g1",
                "data": "hello",
                "data_type": "text",
            },
            will_retry=lambda exc: False,
            completed_episode_uuids=set(),
            completed_episode_results={},
            cancelled_episode_uuids=set(),
            ensure_claim=AsyncMock(),
            mark_episode_done=AsyncMock(),
        )

    async def test_post_write_batch_update_failure_marks_item_failed(self):
        batch_id, item_id = await self._batch_with_item()

        with patch.object(
            ingest_tasks, "add_single_episode", new=AsyncMock(return_value=("real-ep", "n"))
        ), patch.object(ingest_tasks, "get_ontology", return_value=None), patch.object(
            zep_batches, "mark_item_succeeded", new=AsyncMock(side_effect=RuntimeError("disk busy"))
        ):
            with self.assertRaises(RuntimeError):
                await ingest_tasks.run_batch_item(SimpleNamespace(), self._job(batch_id, item_id))

        detail = await zep_batches.get_item(batch_id, item_id)
        self.assertEqual(detail["status"], ITEM_FAILED)
        self.assertEqual(detail["error"], {"message": "disk busy"})
        self.assertEqual((await zep_batches.get_batch(batch_id)).status, BATCH_PARTIAL)


class DeleteEpisodeRouteTests(unittest.IsolatedAsyncioTestCase):
    async def test_bulk_mapping_failure_is_reported_as_409(self):
        queued = EpisodeJobStatus(
            status=STATUS_DONE,
            error=None,
            result_uuid=None,
            episode=None,
            graph_id="g1",
        )
        with patch.object(
            graph_router, "get_graphiti", return_value=SimpleNamespace()
        ), patch.object(
            graph_router, "lookup_episode_job", new=AsyncMock(return_value=queued)
        ):
            with self.assertRaises(HTTPException) as caught:
                await graph_router.delete_episode_by_uuid_route(
                    "ep-1", SimpleNamespace()
                )

        self.assertEqual(caught.exception.status_code, 409)

    async def test_pending_episode_cancelled_without_touching_siblings(self):
        queued = EpisodeJobStatus(
            status=STATUS_PENDING,
            error=None,
            result_uuid=None,
            episode=None,
            graph_id="g1",
        )
        with patch.object(
            graph_router, "get_graphiti", return_value=SimpleNamespace()
        ), patch.object(
            graph_router, "lookup_episode_job", new=AsyncMock(return_value=queued)
        ), patch.object(
            graph_router,
            "cancel_episode_job",
            new=AsyncMock(return_value={"id": 1, "status": STATUS_PENDING, "cancelled": True}),
        ):
            response = await graph_router.delete_episode_by_uuid_route(
                "ep-1", SimpleNamespace()
            )

        self.assertEqual(response["status"], "cancelled")
        self.assertEqual(response["job_status"], STATUS_PENDING)


if __name__ == "__main__":
    unittest.main()
