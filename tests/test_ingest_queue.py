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

from engine import ingest_tasks, zep_batches
from engine.ingest_queue import (
    STATUS_CANCELLED,
    STATUS_DONE,
    STATUS_FAILED,
    STATUS_PENDING,
    STATUS_RUNNING,
    IngestQueue,
    QueueFullError,
    register_episode_hook,
)


async def _wait_idle(queue, timeout: float = 15.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while True:
        stats = await queue.stats()
        if stats["pending"] == 0 and stats["running"] == 0:
            return
        if loop.time() >= deadline:
            raise AssertionError(f"ingest queue never went idle: {stats}")
        await asyncio.sleep(0.02)


async def _wait_for(predicate, timeout: float = 5.0) -> None:
    """Wait for a side effect that lands just after a job's status commits."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition was not met before the timeout")


class IngestQueueTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        self._tmp.close()
        self.db_path = self._tmp.name
        self._original_handlers = dict(ingest_tasks.HANDLERS)
        self._handlers = dict(self._original_handlers)
        ingest_tasks.HANDLERS.clear()
        ingest_tasks.HANDLERS.update(self._handlers)
        self.queues = []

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
            "concurrency": 2,
            "poll_interval": 0.01,
            "max_pending": 100,
            "max_attempts": 3,
            "retry_backoff_seconds": 0.0,
        }
        options.update(kwargs)
        queue = IngestQueue(**options)
        self.queues.append(queue)
        return queue

    async def test_jobs_of_the_same_graph_never_run_concurrently(self):
        state = {"active": {}, "max_active_per_graph": 0}
        done: list[int] = []

        async def handler(graphiti, job):
            graph = job.graph_id
            state["active"][graph] = state["active"].get(graph, 0) + 1
            state["max_active_per_graph"] = max(
                state["max_active_per_graph"], state["active"][graph]
            )
            await asyncio.sleep(0.02)
            state["active"][graph] -= 1
            done.append(job.id)
            return None

        ingest_tasks.HANDLERS["episodes"] = handler
        queue = self._queue(concurrency=3)
        await queue.start()

        for _ in range(4):
            await queue.enqueue(kind="episodes", graph_id="graph-a", payload={})
        for _ in range(2):
            await queue.enqueue(kind="episodes", graph_id="graph-b", payload={})

        await _wait_idle(queue)

        self.assertEqual(len(done), 6)
        self.assertEqual(state["max_active_per_graph"], 1)

    async def test_backpressure_rejects_when_backlog_is_full(self):
        gate = asyncio.Event()

        async def blocking(graphiti, job):
            await gate.wait()
            return None

        ingest_tasks.HANDLERS["episodes"] = blocking
        queue = self._queue(concurrency=1, max_pending=2)
        await queue.start()

        await queue.enqueue(kind="episodes", graph_id="g1", payload={})
        await queue.enqueue(kind="episodes", graph_id="g1", payload={})
        with self.assertRaises(QueueFullError):
            await queue.enqueue(kind="episodes", graph_id="g1", payload={})

        gate.set()
        await _wait_idle(queue)

    async def test_retryable_failure_is_retried_then_succeeds(self):
        attempts = {"n": 0}

        async def flaky(graphiti, job):
            attempts["n"] += 1
            if attempts["n"] == 1:
                raise RuntimeError("429 rate limit exceeded")
            return None

        ingest_tasks.HANDLERS["episodes"] = flaky
        queue = self._queue(concurrency=1, retryable=lambda exc: "429" in str(exc))
        await queue.start()
        await queue.enqueue(kind="episodes", graph_id="g1", payload={})

        await _wait_idle(queue)

        self.assertEqual(attempts["n"], 2)
        self.assertEqual((await queue.stats())["done"], 1)

    async def test_permanent_failure_is_recorded(self):
        async def broken(graphiti, job):
            raise ValueError("schema is invalid")

        ingest_tasks.HANDLERS["episodes"] = broken
        queue = self._queue(concurrency=1, retryable=lambda exc: False)
        await queue.start()
        await queue.enqueue(kind="episodes", graph_id="g1", payload={}, episode_uuids=["ep-1"])

        await _wait_idle(queue)

        stats = await queue.stats()
        self.assertEqual(stats["failed"], 1)
        self.assertEqual(stats["pending"], 0)

    async def test_recovered_job_survives_a_restart(self):
        started = asyncio.Event()
        never = asyncio.Event()

        async def stuck(graphiti, job):
            started.set()
            await never.wait()
            return None

        ingest_tasks.HANDLERS["episodes"] = stuck
        first = self._queue(concurrency=1)
        await first.start()
        await first.enqueue(kind="episodes", graph_id="g1", payload={})
        await asyncio.wait_for(started.wait(), timeout=15)

        await first.stop(grace_seconds=0)
        self.queues.remove(first)

        # The interrupted job is parked back to pending and picked up by a new worker.
        calls: list[int] = []

        async def ok(graphiti, job):
            calls.append(job.id)
            return None

        ingest_tasks.HANDLERS["episodes"] = ok
        second = self._queue(concurrency=1)
        await second.start()
        await _wait_idle(second)

        self.assertEqual(len(calls), 1)
        self.assertEqual((await second.stats())["done"], 1)

    async def test_episode_lookup_and_cancel(self):
        gate = asyncio.Event()

        async def blocking(graphiti, job):
            await gate.wait()
            return None

        ingest_tasks.HANDLERS["episodes"] = blocking
        queue = self._queue(concurrency=1)
        await queue.start()
        # Keep the single worker busy so the job below stays pending.
        await queue.enqueue(kind="episodes", graph_id="blocker", payload={})
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 2
        while (await queue.stats())["running"] == 0 and loop.time() < deadline:
            await asyncio.sleep(0.01)

        await queue.enqueue(
            kind="episodes",
            graph_id="g1",
            payload={"graph_id": "g1", "episodes": [{"uuid": "ep-1", "content": "hello"}]},
            episode_uuids=["ep-1"],
        )

        job = await queue.lookup_episode_job("ep-1")
        self.assertIsNotNone(job)
        self.assertEqual(job.status, STATUS_PENDING)
        self.assertEqual(job.episode["content"], "hello")

        await queue.cancel_episode("ep-1")
        job = await queue.lookup_episode_job("ep-1")
        self.assertEqual(job.status, "cancelled")
        self.assertIsNone(await queue.lookup_episode_job("unknown-episode"))

        gate.set()
        await _wait_idle(queue)

    async def test_episode_hook_receives_terminal_status(self):
        observed: list[tuple[str, str]] = []

        def hook(episode_uuid, outcome):
            observed.append((episode_uuid, outcome.status))

        register_episode_hook(hook)

        async def ok(graphiti, job):
            return "real-episode"

        ingest_tasks.HANDLERS["episodes"] = ok
        queue = self._queue(concurrency=1)
        await queue.start()
        await queue.enqueue(kind="episodes", graph_id="g1", payload={}, episode_uuids=["ep-9"])
        await _wait_idle(queue)
        await _wait_for(lambda: ("ep-9", STATUS_DONE) in observed)

        self.assertIn(("ep-9", STATUS_DONE), observed)

    async def test_episode_lookup_is_an_exact_match(self):
        gate = asyncio.Event()

        async def blocking(graphiti, job):
            await gate.wait()
            return None

        ingest_tasks.HANDLERS["episodes"] = blocking
        queue = self._queue(concurrency=1)
        await queue.start()
        await queue.enqueue(
            kind="episodes",
            graph_id="g1",
            payload={"graph_id": "g1", "episodes": [{"uuid": "a%b", "content": "x"}]},
            episode_uuids=["a%b"],
        )

        self.assertIsNotNone(await queue.lookup_episode_job("a%b"))
        self.assertIsNone(await queue.lookup_episode_job("a_b"))

        gate.set()
        await _wait_idle(queue)

    async def test_mutation_slot_drains_inflight_and_blocks_new_claims(self):
        gate = asyncio.Event()
        started = asyncio.Event()

        async def blocking(graphiti, job):
            started.set()
            await gate.wait()
            return None

        ingest_tasks.HANDLERS["episodes"] = blocking
        queue = self._queue(concurrency=1)
        await queue.start()
        await queue.enqueue(kind="episodes", graph_id="g1", payload={})
        await asyncio.wait_for(started.wait(), timeout=2)

        entered = asyncio.Event()
        release = asyncio.Event()

        async def mutation():
            async with queue.mutation_slot():
                entered.set()
                await release.wait()

        task = asyncio.create_task(mutation())
        await asyncio.sleep(0.02)
        self.assertFalse(entered.is_set())

        gate.set()
        await asyncio.wait_for(entered.wait(), timeout=2)

        started.clear()
        await queue.enqueue(kind="episodes", graph_id="g2", payload={})
        await asyncio.sleep(0.05)
        self.assertFalse(started.is_set())

        release.set()
        await task
        await asyncio.wait_for(started.wait(), timeout=2)
        await _wait_idle(queue)

    async def test_concurrent_mutation_slots_are_serialised_in_process(self):
        """Two callers share _owner_id; they must not both enter the slot."""
        queue = self._queue(concurrency=1)
        await queue.start()
        active = {"n": 0, "max": 0}
        first_entered = asyncio.Event()
        release = asyncio.Event()

        async def mutation():
            async with queue.mutation_slot():
                active["n"] += 1
                active["max"] = max(active["max"], active["n"])
                first_entered.set()
                if active["n"] == 1:
                    await release.wait()
                active["n"] -= 1

        first = asyncio.create_task(mutation())
        await asyncio.wait_for(first_entered.wait(), timeout=2)

        second = asyncio.create_task(mutation())
        await asyncio.sleep(0.1)
        self.assertEqual(active["max"], 1)
        self.assertFalse(second.done())

        release.set()
        await asyncio.gather(first, second)
        self.assertEqual(active["max"], 1)

    async def test_cancel_one_pending_episode_does_not_cancel_siblings(self):
        calls: list[str] = []
        gate = asyncio.Event()

        async def fake_add(graphiti, **kwargs):
            calls.append(kwargs["data"])
            return (f"real-{kwargs['data']}", "name")

        async def blocker(graphiti, job):
            await gate.wait()
            return None

        ingest_tasks.HANDLERS["episodes"] = ingest_tasks.run_episodes
        ingest_tasks.HANDLERS["blocker"] = blocker
        queue = self._queue(concurrency=1)
        await queue.start()
        await queue.enqueue(kind="blocker", graph_id="blocker", payload={})
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 2
        while (await queue.stats())["running"] == 0 and loop.time() < deadline:
            await asyncio.sleep(0.01)

        await queue.enqueue(
            kind="episodes",
            graph_id="g1",
            payload={
                "graph_id": "g1",
                "mode": "single",
                "episodes": [
                    {"uuid": "ep-1", "content": "one", "source": "text"},
                    {"uuid": "ep-2", "content": "two", "source": "text"},
                ],
            },
            episode_uuids=["ep-1", "ep-2"],
        )
        result = await queue.cancel_episode("ep-1")
        self.assertTrue(result["cancelled"])
        self.assertEqual(result["status"], STATUS_PENDING)
        self.assertEqual((await queue.lookup_episode_job("ep-1")).status, STATUS_CANCELLED)
        self.assertEqual((await queue.lookup_episode_job("ep-2")).status, STATUS_PENDING)

        with patch.object(ingest_tasks, "add_single_episode", new=fake_add), patch.object(
            ingest_tasks, "get_ontology", return_value=None
        ):
            gate.set()
            await _wait_idle(queue)

        self.assertEqual(calls, ["two"])

    async def test_cancel_running_episode_is_refused(self):
        started = asyncio.Event()
        release = asyncio.Event()

        async def blocker(graphiti, job):
            started.set()
            await release.wait()
            return None

        ingest_tasks.HANDLERS["blocker"] = blocker
        queue = self._queue(concurrency=1)
        await queue.start()
        await queue.enqueue(
            kind="blocker", graph_id="g1", payload={}, episode_uuids=["ep-run"]
        )
        await asyncio.wait_for(started.wait(), timeout=2)

        result = await queue.cancel_episode("ep-run")
        self.assertFalse(result["cancelled"])
        self.assertEqual(result["status"], STATUS_RUNNING)
        self.assertEqual((await queue.lookup_episode_job("ep-run")).status, STATUS_RUNNING)

        release.set()
        await _wait_idle(queue)

    async def test_heartbeat_renews_lease_and_a_live_job_is_not_stolen(self):
        started = asyncio.Event()
        release = asyncio.Event()
        calls: list[int] = []

        async def blocker(graphiti, job):
            calls.append(job.id)
            started.set()
            await release.wait()
            return None

        ingest_tasks.HANDLERS["blocker"] = blocker
        with patch("engine.ingest_queue.JOB_LEASE_SECONDS", new=1.0), patch(
            "engine.ingest_queue.LEASE_RENEW_INTERVAL_SECONDS", new=0.05
        ):
            first = self._queue(concurrency=1)
            await first.start()
            await first.enqueue(kind="blocker", graph_id="g1", payload={})
            await asyncio.wait_for(started.wait(), timeout=2)

            lease_before = await self._job_lease()
            second = self._queue(concurrency=1)
            await second.start()

            async with asyncio.timeout(2.0):
                lease_after = await self._job_lease()
                while lease_after <= lease_before:
                    await asyncio.sleep(0.01)
                    lease_after = await self._job_lease()
            self.assertGreater(lease_after, lease_before)

            # The lease kept being renewed, so the sibling never re-claimed it.
            self.assertIsNone(await second._claim())
            self.assertEqual(calls, [1])

            release.set()
            await _wait_idle(first)
            await _wait_idle(second)

    async def _job_lease(self) -> str:
        conn = await aiosqlite.connect(self.db_path)
        conn.row_factory = aiosqlite.Row
        try:
            cursor = await conn.execute(
                "SELECT lease_expires_at FROM ingest_jobs ORDER BY id LIMIT 1"
            )
            row = await cursor.fetchone()
            return row["lease_expires_at"]
        finally:
            await conn.close()

    async def test_job_that_lost_its_claim_cannot_finish(self):
        started = asyncio.Event()
        release = asyncio.Event()

        async def handler(graphiti, job):
            started.set()
            await release.wait()
            return "real-episode"

        ingest_tasks.HANDLERS["episodes"] = handler
        queue = self._queue(concurrency=1)
        await queue.start()
        await queue.enqueue(
            kind="episodes", graph_id="g1", payload={}, episode_uuids=["ep-1"]
        )
        await asyncio.wait_for(started.wait(), timeout=2)

        # Simulate another process recovering the job after our lease lapsed.
        conn = await aiosqlite.connect(self.db_path, isolation_level=None)
        try:
            await conn.execute(
                "UPDATE ingest_jobs SET claimed_by = 'other-owner', claim_token = 'other-token'"
            )
        finally:
            await conn.close()

        release.set()
        await asyncio.sleep(0.1)

        stats = await queue.stats()
        self.assertEqual(stats["done"], 0)
        self.assertEqual(stats["running"], 1)
        self.assertEqual((await queue.lookup_episode_job("ep-1")).status, STATUS_RUNNING)

    async def test_partial_success_lookup_reports_error_only_for_failed_episodes(self):
        async def handler(graphiti, job):
            await job.mark_episode_done("ep-1")
            raise ValueError("schema is invalid")

        ingest_tasks.HANDLERS["episodes"] = handler
        queue = self._queue(concurrency=1, max_attempts=1, retryable=lambda exc: False)
        await queue.start()
        await queue.enqueue(
            kind="episodes",
            graph_id="g1",
            payload={},
            episode_uuids=["ep-1", "ep-2"],
        )
        await _wait_idle(queue)

        written = await queue.lookup_episode_job("ep-1")
        missing = await queue.lookup_episode_job("ep-2")
        self.assertEqual(written.status, STATUS_DONE)
        self.assertIsNone(written.error)
        self.assertEqual(missing.status, STATUS_FAILED)
        self.assertIn("schema is invalid", missing.error)

    async def test_stop_parks_an_in_flight_job_for_the_next_process(self):
        started = asyncio.Event()

        async def stuck(graphiti, job):
            started.set()
            await asyncio.Event().wait()

        ingest_tasks.HANDLERS["episodes"] = stuck
        queue = self._queue(concurrency=1)
        await queue.start()
        await queue.enqueue(
            kind="episodes", graph_id="g1", payload={}, episode_uuids=["ep-1"]
        )
        await asyncio.wait_for(started.wait(), timeout=2)

        await queue.stop(grace_seconds=0)
        self.queues.remove(queue)

        conn = await aiosqlite.connect(self.db_path)
        conn.row_factory = aiosqlite.Row
        try:
            cursor = await conn.execute(
                "SELECT status, claimed_by, claim_token FROM ingest_jobs WHERE id = 1"
            )
            row = await cursor.fetchone()
        finally:
            await conn.close()
        self.assertEqual(row["status"], STATUS_PENDING)
        self.assertIsNone(row["claimed_by"])
        self.assertIsNone(row["claim_token"])


class IngestTaskHandlerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        self._tmp.close()
        self.db_path = self._tmp.name
        await zep_batches.init_store(self.db_path)

    async def asyncTearDown(self):
        await zep_batches.close_store()
        await asyncio.sleep(0)
        os.unlink(self.db_path)

    async def _batch_with_item(self, data: str = "hello") -> tuple[str, str, str]:
        batch = await zep_batches.create_batch()
        # Items may only be added while the batch is a draft.
        details = await zep_batches.add_items(
            batch.batch_id,
            [{"type": "graph_episode", "graph_id": "graph-1", "data": data}],
        )
        await zep_batches.mark_batch_processing(batch.batch_id)
        await zep_batches.mark_item_processing(batch.batch_id, details[0]["item_id"])
        return batch.batch_id, details[0]["item_id"], details[0]["episode_uuid"]

    def _batch_job(self, batch_id: str, item_id: str, **overrides) -> SimpleNamespace:
        options = {
            "graph_id": "graph-1",
            "payload": {
                "batch_id": batch_id,
                "item_id": item_id,
                "graph_id": "graph-1",
                "data": "hello",
                "data_type": "text",
            },
            "will_retry": lambda exc: False,
            "completed_episode_uuids": set(),
            "completed_episode_results": {},
            "cancelled_episode_uuids": set(),
            "ensure_claim": AsyncMock(),
            "mark_episode_done": AsyncMock(),
        }
        options.update(overrides)
        return SimpleNamespace(**options)

    async def test_run_episodes_single_mode_uses_ontology_and_reports_uuid(self):
        graphiti = SimpleNamespace()
        job = SimpleNamespace(
            graph_id="graph-1",
            payload={
                "graph_id": "graph-1",
                "user_id": None,
                "mode": "single",
                "episodes": [
                    {
                        "uuid": "ep-1",
                        "content": "hello",
                        "source": "text",
                        "source_description": "user",
                        "reference_time": "2026-01-01T00:00:00+00:00",
                    }
                ],
            },
            completed_episode_uuids=set(),
            cancelled_episode_uuids=set(),
            ensure_claim=AsyncMock(),
            mark_episode_done=AsyncMock(),
        )
        observed: list[tuple[str, str]] = []

        with patch.object(
            ingest_tasks, "add_single_episode", new=AsyncMock(return_value=("real-uuid", "name"))
        ) as add_episode, patch.object(
            ingest_tasks,
            "notify_episode",
            side_effect=lambda uid, outcome: observed.append((uid, outcome.status)),
        ), patch.object(ingest_tasks, "get_ontology", return_value=None):
            result = await ingest_tasks.run_episodes(graphiti, job)

        self.assertEqual(result, "real-uuid")
        self.assertEqual(add_episode.await_args.kwargs["graph_id"], "graph-1")
        self.assertEqual(observed, [("ep-1", STATUS_DONE)])

    async def test_run_batch_item_updates_durable_batch_state(self):
        batch_id, item_id, placeholder = await self._batch_with_item()
        job = self._batch_job(batch_id, item_id)

        with patch.object(
            ingest_tasks, "add_single_episode", new=AsyncMock(return_value=("real-ep", "name"))
        ), patch.object(ingest_tasks, "get_ontology", return_value=None):
            await ingest_tasks.run_batch_item(SimpleNamespace(), job)

        detail = await zep_batches.get_item(batch_id, item_id)
        self.assertEqual(detail["status"], "succeeded")
        self.assertEqual(detail["result_uuid"], "real-ep")
        self.assertEqual(detail["episode_uuid"], placeholder)
        self.assertEqual((await zep_batches.get_batch(batch_id)).status, "succeeded")

    async def test_run_batch_item_returns_existing_uuid_without_writing(self):
        batch_id, item_id, _placeholder = await self._batch_with_item()
        await zep_batches.mark_item_succeeded(batch_id, item_id, "already-written")
        job = self._batch_job(batch_id, item_id)

        with patch.object(
            ingest_tasks, "add_single_episode", new=AsyncMock()
        ) as add_episode:
            result = await ingest_tasks.run_batch_item(SimpleNamespace(), job)

        self.assertEqual(result, "already-written")
        add_episode.assert_not_awaited()

    async def test_run_batch_item_skips_write_when_progress_is_already_persisted(self):
        """Crash after the graph write but before the batch row update."""
        batch_id, item_id, placeholder = await self._batch_with_item()
        job = self._batch_job(
            batch_id,
            item_id,
            completed_episode_uuids={placeholder},
            completed_episode_results={placeholder: "real-ep"},
        )

        with patch.object(
            ingest_tasks, "add_single_episode", new=AsyncMock()
        ) as add_episode:
            result = await ingest_tasks.run_batch_item(SimpleNamespace(), job)

        self.assertEqual(result, "real-ep")
        add_episode.assert_not_awaited()
        detail = await zep_batches.get_item(batch_id, item_id)
        self.assertEqual(detail["status"], "succeeded")

    async def test_run_batch_item_keeps_processing_when_retry_is_pending(self):
        batch_id, item_id, _placeholder = await self._batch_with_item()
        job = self._batch_job(batch_id, item_id, will_retry=lambda exc: True)

        with patch.object(
            ingest_tasks,
            "add_single_episode",
            new=AsyncMock(side_effect=RuntimeError("429 rate limit")),
        ), patch.object(ingest_tasks, "get_ontology", return_value=None):
            with self.assertRaises(RuntimeError):
                await ingest_tasks.run_batch_item(SimpleNamespace(), job)

        detail = await zep_batches.get_item(batch_id, item_id)
        self.assertEqual(detail["status"], "processing")
        self.assertIsNone(detail["error"])

    async def test_run_batch_item_marks_permanent_failure(self):
        batch_id, item_id, _placeholder = await self._batch_with_item()
        job = self._batch_job(batch_id, item_id, will_retry=lambda exc: False)

        with patch.object(
            ingest_tasks,
            "add_single_episode",
            new=AsyncMock(side_effect=ValueError("bad episode")),
        ), patch.object(ingest_tasks, "get_ontology", return_value=None):
            with self.assertRaises(ValueError):
                await ingest_tasks.run_batch_item(SimpleNamespace(), job)

        detail = await zep_batches.get_item(batch_id, item_id)
        self.assertEqual(detail["status"], "failed")
        self.assertEqual(detail["error"], {"message": "bad episode"})
        self.assertEqual((await zep_batches.get_batch(batch_id)).status, "partial")


class MultiProcessQueueTests(unittest.IsolatedAsyncioTestCase):
    """Guarantees that must hold when several API processes share one DB."""

    async def asyncSetUp(self):
        self._tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        self._tmp.close()
        self.db_path = self._tmp.name
        self._original_handlers = dict(ingest_tasks.HANDLERS)
        ingest_tasks.HANDLERS.clear()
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
            "max_pending": 1000,
            "max_attempts": 1,
            "retry_backoff_seconds": 0.0,
        }
        options.update(kwargs)
        queue = IngestQueue(**options)
        self.queues.append(queue)
        return queue

    async def _set_running_owner(self, claimed_by: str, lease_expires_at: str) -> None:
        conn = await aiosqlite.connect(self.db_path, isolation_level=None)
        try:
            await conn.execute(
                "UPDATE ingest_jobs SET claimed_by = ?, lease_expires_at = ? WHERE status = ?",
                (claimed_by, lease_expires_at, "running"),
            )
        finally:
            await conn.close()

    async def test_startup_does_not_steal_another_process_live_job(self):
        started = asyncio.Event()
        release = asyncio.Event()
        calls: list[int] = []

        async def handler(graphiti, job):
            calls.append(job.id)
            started.set()
            await release.wait()
            return None

        ingest_tasks.HANDLERS["episodes"] = handler
        first = self._queue()
        await first.start()
        await first.enqueue(kind="episodes", graph_id="g1", payload={})
        await asyncio.wait_for(started.wait(), timeout=2)

        # A second process opening the same database must not replay a job whose
        # lease is still live.
        second = self._queue()
        await second.start()
        await asyncio.sleep(0.1)
        self.assertEqual((await second.stats())["running"], 1)
        self.assertEqual(calls, [1])

        release.set()
        await _wait_idle(first)
        await _wait_idle(second)

    async def test_expired_lease_is_recovered_by_another_process(self):
        started = asyncio.Event()
        never = asyncio.Event()

        async def stuck(graphiti, job):
            started.set()
            await never.wait()
            return None

        ingest_tasks.HANDLERS["episodes"] = stuck
        first = self._queue(max_attempts=2)
        await first.start()
        await first.enqueue(kind="episodes", graph_id="g1", payload={})
        await asyncio.wait_for(started.wait(), timeout=15)
        # Simulate a process that died: its owner id is gone and the lease lapsed.
        await self._set_running_owner("dead-owner", "2000-01-01T00:00:00+00:00")
        await first.stop(grace_seconds=0)
        self.queues.remove(first)

        recovered: list[int] = []

        async def ok(graphiti, job):
            recovered.append(job.id)
            return None

        ingest_tasks.HANDLERS["episodes"] = ok
        second = self._queue()
        await second.start()
        await _wait_idle(second)

        self.assertEqual(len(recovered), 1)
        self.assertEqual((await second.stats())["done"], 1)

    async def test_graph_lease_serialises_same_graph_across_processes(self):
        state = {"active": {}, "max": {}}
        g1_started = asyncio.Event()
        g1_release = asyncio.Event()
        g2_started = asyncio.Event()

        async def handler(graphiti, job):
            graph = job.graph_id
            state["active"][graph] = state["active"].get(graph, 0) + 1
            state["max"][graph] = max(state["max"].get(graph, 0), state["active"][graph])
            if graph == "g1" and not g1_started.is_set():
                g1_started.set()
                await g1_release.wait()
            if graph == "g2":
                g2_started.set()
            await asyncio.sleep(0.01)
            state["active"][graph] -= 1
            return None

        ingest_tasks.HANDLERS["episodes"] = handler
        # The concurrency budget is global across processes, so both processes
        # together may run two jobs; g1 still serialises on its graph lease.
        first = self._queue(concurrency=2)
        second = self._queue(concurrency=2)
        await first.start()
        await second.start()

        await first.enqueue(kind="episodes", graph_id="g1", payload={})
        await asyncio.wait_for(g1_started.wait(), timeout=2)
        await second.enqueue(kind="episodes", graph_id="g1", payload={})
        await second.enqueue(kind="episodes", graph_id="g2", payload={})

        # A different graph proceeds while g1 is leased; the second g1 waits.
        await asyncio.wait_for(g2_started.wait(), timeout=2)
        self.assertEqual(state["active"]["g1"], 1)

        g1_release.set()
        await _wait_idle(first)
        await _wait_idle(second)

        self.assertEqual(state["max"]["g1"], 1)
        self.assertEqual((await first.stats())["done"], 3)

    async def test_backlog_cap_is_atomic_across_processes(self):
        gate = asyncio.Event()

        async def blocking(graphiti, job):
            await gate.wait()
            return None

        ingest_tasks.HANDLERS["episodes"] = blocking
        first = self._queue(max_pending=5)
        second = self._queue(max_pending=5)
        await first.start()
        await second.start()

        results = await asyncio.gather(
            *[
                queue.enqueue(kind="episodes", graph_id="g1", payload={})
                for queue in (first, second)
                for _ in range(10)
            ],
            return_exceptions=True,
        )
        accepted = sum(1 for result in results if not isinstance(result, BaseException))
        rejected = sum(1 for result in results if isinstance(result, QueueFullError))

        self.assertEqual(accepted, 5)
        self.assertEqual(rejected, 15)

        gate.set()
        await _wait_idle(first)
        await _wait_idle(second)

    async def test_claim_is_not_starved_by_a_deep_single_graph_backlog(self):
        started = asyncio.Event()
        graph_b_started = asyncio.Event()
        gate = asyncio.Event()

        async def handler(graphiti, job):
            if job.graph_id == "graph-a" and not started.is_set():
                started.set()
                await gate.wait()
            if job.graph_id == "graph-b":
                graph_b_started.set()
            return None

        ingest_tasks.HANDLERS["episodes"] = handler
        queue = self._queue(max_pending=1000, concurrency=2)
        await queue.start()
        for _ in range(150):
            await queue.enqueue(kind="episodes", graph_id="graph-a", payload={})
        await queue.enqueue(kind="episodes", graph_id="graph-b", payload={})
        await asyncio.wait_for(started.wait(), timeout=2)

        # With the old "first 100 rows then skip active graphs" window graph-b
        # (row 151) was never seen while graph-a was leased.
        await asyncio.wait_for(graph_b_started.wait(), timeout=2)

        # Only the claim window matters here; do not drain 150 test jobs.
        gate.set()
        await queue.stop(grace_seconds=0)
        self.queues.remove(queue)

    async def test_retry_skips_episodes_already_written(self):
        calls: list[str] = []

        async def fake_add(graphiti, **kwargs):
            data = kwargs["data"]
            calls.append(data)
            if data == "two" and calls.count("two") == 1:
                raise RuntimeError("429 rate limit exceeded")
            return (f"real-{data}", "name")

        ingest_tasks.HANDLERS["episodes"] = ingest_tasks.run_episodes
        queue = self._queue(
            max_attempts=2,
            retryable=lambda exc: "429" in str(exc),
        )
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
            await _wait_idle(queue)

        self.assertEqual(calls, ["one", "two", "two"])
        self.assertEqual((await queue.stats())["done"], 1)

    async def test_permanent_failure_reports_partial_success(self):
        observed: dict[str, object] = {}

        def hook(episode_uuid, outcome):
            observed[episode_uuid] = outcome

        register_episode_hook(hook)

        async def handler(graphiti, job):
            await job.mark_episode_done("ep-1")
            raise ValueError("schema is invalid")

        ingest_tasks.HANDLERS["episodes"] = handler
        queue = self._queue(max_attempts=1, retryable=lambda exc: False)
        await queue.start()
        await queue.enqueue(
            kind="episodes",
            graph_id="g1",
            payload={},
            episode_uuids=["ep-1", "ep-2"],
        )
        await _wait_idle(queue)
        await _wait_for(lambda: "ep-1" in observed and "ep-2" in observed)

        self.assertEqual(observed["ep-1"].status, STATUS_DONE)
        self.assertIsNone(observed["ep-1"].error)
        self.assertEqual(observed["ep-2"].status, STATUS_FAILED)
        self.assertIn("schema is invalid", observed["ep-2"].error)
        self.assertEqual((await queue.stats())["failed"], 1)

    async def test_mutation_lock_blocks_claims_in_other_processes(self):
        started = asyncio.Event()
        held = asyncio.Event()
        release = asyncio.Event()

        async def handler(graphiti, job):
            started.set()
            return None

        ingest_tasks.HANDLERS["episodes"] = handler
        first = self._queue()
        second = self._queue()
        await first.start()
        await second.start()

        async def mutation():
            async with first.mutation_slot():
                held.set()
                await release.wait()

        task = asyncio.create_task(mutation())
        await asyncio.wait_for(held.wait(), timeout=2)

        await second.enqueue(kind="episodes", graph_id="g2", payload={})
        await asyncio.sleep(0.1)
        self.assertFalse(started.is_set())

        release.set()
        await task
        await asyncio.wait_for(started.wait(), timeout=2)
        await _wait_idle(first)
        await _wait_idle(second)

    async def test_session_memory_retry_skips_messages_already_written(self):
        calls: list[str] = []

        async def fake_add_message(graphiti, session_id, message):
            calls.append(message["content"])
            if message["content"] == "two" and calls.count("two") == 1:
                raise RuntimeError("429 rate limit exceeded")

        ingest_tasks.HANDLERS["session_memory"] = ingest_tasks.run_session_memory
        queue = self._queue(
            max_attempts=2, retryable=lambda exc: "429" in str(exc)
        )
        await queue.start()
        payload = {
            "session_id": "s1",
            "messages": [
                {"role": "user", "content": "one"},
                {"role": "user", "content": "two"},
            ],
            "episode_uuids": ["m-1", "m-2"],
        }
        with patch.object(ingest_tasks, "add_message_to_graph", new=fake_add_message):
            await queue.enqueue(
                kind="session_memory",
                graph_id="s1",
                payload=payload,
                episode_uuids=["m-1", "m-2"],
            )
            await _wait_idle(queue)

        # "one" was written exactly once; the retry only replayed "two".
        self.assertEqual(calls, ["one", "two", "two"])
        self.assertEqual((await queue.stats())["done"], 1)

    # Long on purpose: it exercises the full two-process batch-item path
    # (write, state update, restart, redelivery) which cannot be split without
    # losing the ordering the test exists to pin down.
    async def test_batch_item_is_idempotent_across_processes_and_updates_state(self):
        batch = await zep_batches.create_batch()
        created = await zep_batches.add_items(
            batch.batch_id,
            [{"type": "graph_episode", "graph_id": "g1", "data": "hello"}],
        )
        await zep_batches.mark_batch_processing(batch.batch_id)
        item = created[0]
        payload = {
            "batch_id": batch.batch_id,
            "item_id": item["item_id"],
            "graph_id": "g1",
            "data": "hello",
            "data_type": "text",
            "source_description": "batch",
            "created_at": None,
            "user_id": None,
            "episode_uuid": item["episode_uuid"],
        }
        written: list[str] = []

        async def fake_add(graphiti, **kwargs):
            written.append(kwargs["data"])
            return ("real-ep", "name")

        ingest_tasks.HANDLERS["batch_item"] = ingest_tasks.run_batch_item
        first = self._queue()
        await first.start()
        with patch.object(ingest_tasks, "add_single_episode", new=fake_add), patch.object(
            ingest_tasks, "get_ontology", return_value=None
        ):
            await first.enqueue(
                kind="batch_item",
                graph_id="g1",
                payload=payload,
                episode_uuids=[item["episode_uuid"]],
            )
            await _wait_idle(first)

            detail = await zep_batches.get_item(batch.batch_id, item["item_id"])
            self.assertEqual(detail["status"], "succeeded")
            self.assertEqual(detail["result_uuid"], "real-ep")
            self.assertEqual(
                (await zep_batches.get_batch(batch.batch_id)).status, "succeeded"
            )

            # Simulate a restart/redelivery in another process sharing the DB.
            await first.stop(grace_seconds=0)
            self.queues.remove(first)
            second = self._queue()
            await second.start()
            await second.enqueue(
                kind="batch_item",
                graph_id="g1",
                payload=payload,
                episode_uuids=[item["episode_uuid"]],
            )
            await _wait_idle(second)

        self.assertEqual(written, ["hello"])  # not written twice

    async def test_bulk_write_persists_placeholder_to_real_uuid_mapping(self):
        class _BulkGraphiti:
            async def add_episode_bulk(self, raw_episodes, **kwargs):
                return SimpleNamespace(
                    episodes=[
                        SimpleNamespace(uuid=f"real-{episode.name}")
                        for episode in raw_episodes
                    ]
                )

        ingest_tasks.HANDLERS["episodes"] = ingest_tasks.run_episodes
        queue = self._queue(graphiti=_BulkGraphiti())
        await queue.start()
        payload = {
            "graph_id": "g1",
            "mode": "bulk",
            "episodes": [
                {"uuid": "ep-1", "name": "one", "content": "a", "source": "text"},
                {"uuid": "ep-2", "name": "two", "content": "b", "source": "text"},
            ],
        }
        with patch.object(ingest_tasks, "get_ontology", return_value=None):
            await queue.enqueue(
                kind="episodes",
                graph_id="g1",
                payload=payload,
                episode_uuids=["ep-1", "ep-2"],
            )
            await _wait_idle(queue)

        first = await queue.lookup_episode_job("ep-1")
        second = await queue.lookup_episode_job("ep-2")
        self.assertEqual(first.result_uuid, "real-one")
        self.assertEqual(second.result_uuid, "real-two")

    async def test_concurrent_startup_migrates_an_old_schema(self):
        # Simulate a database created before claim_token / cancelled existed.
        conn = await aiosqlite.connect(self.db_path, isolation_level=None)
        try:
            await conn.execute(
                "CREATE TABLE ingest_jobs ("
                "id INTEGER PRIMARY KEY AUTOINCREMENT, graph_id TEXT NOT NULL, "
                "kind TEXT NOT NULL, payload TEXT NOT NULL, "
                "status TEXT NOT NULL DEFAULT 'pending', "
                "attempts INTEGER NOT NULL DEFAULT 0, "
                "max_attempts INTEGER NOT NULL DEFAULT 3, "
                "episode_uuids TEXT NOT NULL DEFAULT '[]', result_uuid TEXT, "
                "last_error TEXT, not_before TEXT, created_at TEXT NOT NULL, "
                "started_at TEXT, finished_at TEXT)"
            )
            await conn.execute(
                "CREATE TABLE ingest_job_episodes ("
                "episode_uuid TEXT PRIMARY KEY, job_id INTEGER NOT NULL, "
                "created_at TEXT NOT NULL)"
            )
        finally:
            await conn.close()

        queues = [self._queue() for _ in range(3)]
        await asyncio.gather(*(queue.start() for queue in queues))

        conn = await aiosqlite.connect(self.db_path)
        conn.row_factory = aiosqlite.Row
        try:
            job_columns = {
                row["name"]
                for row in await (await conn.execute("PRAGMA table_info(ingest_jobs)")).fetchall()
            }
            episode_columns = {
                row["name"]
                for row in await (
                    await conn.execute("PRAGMA table_info(ingest_job_episodes)")
                ).fetchall()
            }
        finally:
            await conn.close()

        self.assertTrue({"claimed_by", "claim_token", "lease_expires_at"} <= job_columns)
        self.assertTrue({"done", "cancelled", "result_uuid"} <= episode_columns)
        for queue in queues:
            await queue.stop(grace_seconds=0)
        self.queues.clear()


if __name__ == "__main__":
    unittest.main()
