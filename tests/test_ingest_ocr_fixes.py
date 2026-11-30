"""Regression tests for the OCR review findings (fencing, cap, cache, recovery)."""

import asyncio
import os
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

os.environ.setdefault("LLM_API_KEY", "test-key")
os.environ.setdefault("LLM_BASE_URL", "http://localhost:11111/v1")
os.environ.setdefault("LLM_MODEL", "test-model")

from fastapi import HTTPException

from config import settings
from engine import ingest_tasks, zep_batches
from engine.data_ingestion import MAX_DATA_SIZE
from engine.graphiti_engine import add_message_to_graph
from engine.ingest_queue import (
    STATUS_CANCELLED,
    STATUS_DONE,
    STATUS_RUNNING,
    EpisodeJobStatus,
    IngestJob,
    IngestQueue,
    register_episode_hook,
)
from engine.time_utils import now_iso
from engine.zep_batches import BatchTooLargeError, ITEM_FAILED
from models.graph import (
    EpisodeBatchItem,
    GraphAddBatchRequest,
    BatchItemsRequest,
    MAX_LIST_CURSOR,
    clamp_cursor,
)
from models.memory import AddMemoryRequest, Message
from routers import batches as batches_router
from routers import graph as graph_router
from routers import memory as memory_router


async def _wait_idle(queue: IngestQueue, timeout: float = 5.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        stats = await queue.stats()
        if stats["pending"] == 0 and stats["running"] == 0:
            return
        await asyncio.sleep(0.02)
    raise AssertionError(f"ingest queue never went idle: {await queue.stats()}")


class _FakeCursor:
    async def fetchone(self):
        return {"session_id": "s1"}


class _FakeDB:
    async def execute(self, *args, **kwargs):
        return _FakeCursor()


class QueueOcrFixTests(unittest.IsolatedAsyncioTestCase):
    async def test_stale_heartbeat_keeps_new_claim_for_same_job(self):
        queue = self._queue()
        await queue.start()
        queue._active_claims[1] = ("old-claim", "g1")
        renew_job_lease = queue._renew_job_lease

        async def renew_after_reclaim(conn, **claim):
            queue._active_claims[1] = ("new-claim", "g1")
            return await renew_job_lease(conn, **claim)

        with patch.object(queue, "_renew_job_lease", side_effect=renew_after_reclaim):
            await queue._renew_own_leases()
        self.assertEqual(queue._active_claims.get(1), ("new-claim", "g1"))

    async def test_stale_heartbeat_keeps_new_mutation_lock_token(self):
        queue = self._queue()
        await queue.start()
        queue._mutation_token = "old-token"

        async def renew_after_reacquire(conn, sql, params):
            queue._mutation_token = "new-token"
            return await conn.execute(sql, params)

        with patch("engine.ingest_queue.execute_retrying", side_effect=renew_after_reacquire):
            await queue._renew_mutation_lease(queue._renew_conn)
        self.assertEqual(queue._mutation_token, "new-token")

    async def test_heartbeat_does_not_restore_a_finished_jobs_graph_lease(self):
        queue = self._queue()
        await queue.start()
        conn = queue._conn
        now = now_iso()
        await conn.execute(
            "INSERT INTO ingest_jobs (id, graph_id, kind, payload, status, "
            "claim_token, created_at, lease_expires_at) "
            "VALUES (1, 'g1', 'episodes', '{}', 'running', 'claim', ?, ?)",
            (now, now),
        )

        async def finish_between_renewals(connection, sql, params):
            cursor = await connection.execute(sql, params)
            if sql.startswith("UPDATE ingest_jobs"):
                await conn.execute(
                    "UPDATE ingest_jobs SET status = 'done', claim_token = NULL WHERE id = 1"
                )
            return cursor

        with patch("engine.ingest_queue.execute_retrying", side_effect=finish_between_renewals):
            await queue._renew_job_lease(
                queue._renew_conn,
                job_id=1,
                claim_token="claim",
                graph_id="g1",
                job_expiry=now,
                graph_expiry=now,
            )
        self.assertEqual(await conn.execute_fetchall("SELECT graph_id FROM graph_leases"), [])

    async def test_start_failure_closes_sqlite_connection(self):
        queue = self._queue()
        connections = []

        async def fail_setup(conn):
            connections.append(conn)
            raise RuntimeError("setup failed")

        try:
            with patch("engine.ingest_queue.set_wal", side_effect=fail_setup):
                with self.assertRaisesRegex(RuntimeError, "setup failed"):
                    await queue.start()
            with self.assertRaises(ValueError):
                await connections[0].execute("SELECT 1")
        finally:
            for conn in connections:
                await conn.close()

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

    async def test_enqueue_same_live_episode_returns_existing_job(self):
        gate = asyncio.Event()

        async def blocking(graphiti, job):
            await gate.wait()
            return None

        ingest_tasks.HANDLERS["episodes"] = blocking
        queue = self._queue()
        await queue.start()
        first = await queue.enqueue(
            kind="episodes", graph_id="g1", payload={}, episode_uuids=["ep-1"]
        )
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 2
        while (await queue.stats())["running"] == 0 and loop.time() < deadline:
            await asyncio.sleep(0.01)

        second = await queue.enqueue(
            kind="episodes", graph_id="g1", payload={}, episode_uuids=["ep-1"]
        )

        self.assertEqual(first, second)
        stats = await queue.stats()
        self.assertEqual(stats["pending"] + stats["running"], 1)
        gate.set()
        await _wait_idle(queue)

    async def test_mutation_token_is_published_only_after_acquire(self):
        queue = self._queue()
        await queue.start()
        observed: dict[str, str | None] = {}

        async def fake_acquire(token, deadline):
            observed["at_acquire"] = queue._mutation_token

        async def fake_release(token):
            return None

        with patch.object(queue, "_acquire_mutation_lock", new=fake_acquire), patch.object(
            queue, "_holds_mutation_lock", new=AsyncMock(return_value=True)
        ), patch.object(queue, "_release_mutation_lock", new=fake_release):
            async with queue.mutation_slot():
                observed["in_body"] = queue._mutation_token

        self.assertIsNone(observed["at_acquire"])
        self.assertIsNotNone(observed["in_body"])

    async def test_graph_lease_release_is_fenced_by_claim_token(self):
        queue = self._queue()
        await queue.start()
        expires_at = (datetime.now(timezone.utc) + timedelta(seconds=60)).isoformat()
        await queue._conn.execute(
            "INSERT INTO graph_leases (graph_id, owner, claim_token, expires_at) "
            "VALUES (?, ?, ?, ?)",
            ("g1", queue.owner_id, "new-token", expires_at),
        )
        await queue._conn.commit()

        old_job = IngestJob(
            id=1,
            graph_id="g1",
            kind="episodes",
            payload={},
            attempts=1,
            max_attempts=1,
            claim_token="old-token",
        )
        await queue._release_graph_lease(old_job)
        cursor = await queue._conn.execute(
            "SELECT claim_token FROM graph_leases WHERE graph_id = ?", ("g1",)
        )
        row = await cursor.fetchone()
        await cursor.close()
        self.assertIsNotNone(row)
        self.assertEqual(row["claim_token"], "new-token")

        new_job = IngestJob(
            id=2,
            graph_id="g1",
            kind="episodes",
            payload={},
            attempts=1,
            max_attempts=1,
            claim_token="new-token",
        )
        await queue._release_graph_lease(new_job)
        cursor = await queue._conn.execute(
            "SELECT 1 FROM graph_leases WHERE graph_id = ?", ("g1",)
        )
        self.assertIsNone(await cursor.fetchone())
        await cursor.close()

    async def test_claim_skips_a_graph_still_active_in_this_process(self):
        gate = asyncio.Event()

        async def blocking(graphiti, job):
            await gate.wait()
            return None

        ingest_tasks.HANDLERS["episodes"] = blocking
        queue = self._queue(concurrency=2)
        await queue.start()
        await queue.enqueue(kind="episodes", graph_id="g1", payload={})
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 2
        while (await queue.stats())["running"] == 0 and loop.time() < deadline:
            await asyncio.sleep(0.01)
        # Simulate a stalled heartbeat: the lease is expired while job 1 still runs.
        await queue._conn.execute(
            "UPDATE graph_leases SET expires_at = ? WHERE graph_id = ?",
            ("2000-01-01T00:00:00+00:00", "g1"),
        )
        await queue._conn.commit()

        await queue.enqueue(kind="episodes", graph_id="g1", payload={})
        await asyncio.sleep(0.1)

        stats = await queue.stats()
        self.assertEqual(stats["running"], 1)
        self.assertEqual(stats["pending"], 1)
        gate.set()
        await _wait_idle(queue)

    async def test_claim_skips_graph_with_a_live_job_in_another_queue(self):
        gate = asyncio.Event()

        async def blocking(graphiti, job):
            await gate.wait()
            return None

        ingest_tasks.HANDLERS["episodes"] = blocking
        first = self._queue(concurrency=1)
        await first.start()
        await first.enqueue(kind="episodes", graph_id="g1", payload={})
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 2
        while (await first.stats())["running"] == 0 and loop.time() < deadline:
            await asyncio.sleep(0.01)

        # Simulate a cleanup deleting the graph lease while the job lease is live.
        await first._conn.execute("DELETE FROM graph_leases WHERE graph_id = 'g1'")
        await first._conn.commit()

        second = self._queue(concurrency=1)
        await second.start()
        await second.enqueue(kind="episodes", graph_id="g1", payload={})
        await asyncio.sleep(0.1)

        # The live running job (not the graph lease) protects the graph.
        self.assertFalse(second._active_claims)
        gate.set()
        await _wait_idle(first)
        await _wait_idle(second)

    async def test_enqueue_rejects_placeholder_owned_by_another_graph(self):
        gate = asyncio.Event()

        async def blocking(graphiti, job):
            await gate.wait()
            return None

        ingest_tasks.HANDLERS["episodes"] = blocking
        queue = self._queue()
        await queue.start()
        await queue.enqueue(
            kind="episodes", graph_id="g1", payload={}, episode_uuids=["ep-1"]
        )
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 2
        while (await queue.stats())["running"] == 0 and loop.time() < deadline:
            await asyncio.sleep(0.01)

        with self.assertRaises(ValueError):
            await queue.enqueue(
                kind="episodes", graph_id="g2", payload={}, episode_uuids=["ep-1"]
            )
        gate.set()
        await _wait_idle(queue)

    async def test_forget_episode_keeps_cancelled_marker_for_live_job(self):
        gate = asyncio.Event()

        async def blocking(graphiti, job):
            await gate.wait()
            return None

        ingest_tasks.HANDLERS["episodes"] = blocking
        queue = self._queue()
        await queue.start()
        cursor = await queue._conn.execute(
            "INSERT INTO ingest_jobs (graph_id, kind, payload, status, "
            "max_attempts, episode_uuids, created_at) "
            "VALUES ('g1', 'episodes', '{}', 'pending', 1, '[\"ep-1\"]', ?)",
            (now_iso(),),
        )
        job_id = cursor.lastrowid
        await cursor.close()
        await queue._conn.execute(
            "INSERT INTO ingest_job_episodes (episode_uuid, job_id, done, "
            "cancelled, result_uuid, created_at) VALUES ('ep-1', ?, 1, 0, 'real-1', ?)",
            (job_id, now_iso()),
        )
        await queue._conn.commit()

        await queue.forget_episode("ep-1")

        cursor = await queue._conn.execute(
            "SELECT done, cancelled FROM ingest_job_episodes WHERE episode_uuid = 'ep-1'"
        )
        row = await cursor.fetchone()
        await cursor.close()
        self.assertIsNotNone(row)
        self.assertEqual(row["done"], 1)
        # The live job must not rewrite the deleted episode on retry.
        self.assertEqual(row["cancelled"], 1)
        gate.set()
        await _wait_idle(queue)

    async def test_lookup_survives_job_cleanup_with_alias_row(self):
        queue = self._queue()
        await queue.start()
        await queue._conn.execute(
            "INSERT INTO ingest_job_episodes (episode_uuid, job_id, done, "
            "cancelled, result_uuid, created_at) "
            "VALUES ('ep-2', 999, 1, 0, 'real-2', ?)",
            (now_iso(),),
        )
        await queue._conn.commit()

        result = await queue.lookup_episode_job("ep-2")

        self.assertIsNotNone(result)
        self.assertEqual(result.status, STATUS_DONE)
        self.assertEqual(result.result_uuid, "real-2")

    async def test_failed_job_cap_preserves_completed_episode_alias(self):
        queue = self._queue()
        await queue.start()
        now = now_iso()
        await queue._conn.execute(
            "INSERT INTO ingest_jobs (id, graph_id, kind, payload, status, "
            "created_at, finished_at) VALUES (1, 'g1', 'episodes', '{}', 'failed', ?, ?)",
            (now, now),
        )
        await queue._conn.execute(
            "INSERT INTO ingest_job_episodes (episode_uuid, job_id, done, "
            "result_uuid, created_at) VALUES ('ep-kept', 1, 1, 'real-kept', ?)",
            (now,),
        )
        with patch("engine.ingest_queue.MAX_FAILED_JOBS", 0):
            await queue._cleanup_finished(force=True)
        self.assertEqual((await queue.stats())["failed"], 0)
        alias = await queue.lookup_episode_job("ep-kept")
        self.assertIsNotNone(alias)
        self.assertEqual(alias.result_uuid, "real-kept")

    async def test_cancelled_episode_notifies_terminal_outcome(self):
        observed: list[tuple[str, str]] = []

        def hook(episode_uuid, outcome):
            observed.append((episode_uuid, outcome.status))

        register_episode_hook(hook)
        gate = asyncio.Event()

        async def blocking(graphiti, job):
            await gate.wait()
            return None

        ingest_tasks.HANDLERS["episodes"] = blocking
        queue = self._queue()
        await queue.start()
        await queue.enqueue(kind="episodes", graph_id="blocker", payload={})
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 2
        while (await queue.stats())["running"] == 0 and loop.time() < deadline:
            await asyncio.sleep(0.01)
        await queue.enqueue(
            kind="episodes",
            graph_id="g1",
            payload={"graph_id": "g1", "episodes": [{"uuid": "ep-9", "content": "x"}]},
            episode_uuids=["ep-9"],
        )
        result = await queue.cancel_episode("ep-9")

        self.assertTrue(result["cancelled"])
        self.assertIn(("ep-9", STATUS_CANCELLED), observed)
        gate.set()
        await _wait_idle(queue)


class RouteAndStoreOcrFixTests(unittest.IsolatedAsyncioTestCase):
    async def test_graph_batch_over_cap_is_rejected(self):
        body = GraphAddBatchRequest(
            graph_id="g1",
            episodes=[
                EpisodeBatchItem(data="x")
                for _ in range(settings.graph_max_batch_size + 1)
            ],
        )
        with self.assertRaises(HTTPException) as caught:
            await graph_router.graph_add_batch(body)
        self.assertEqual(caught.exception.status_code, 422)

    async def test_add_items_over_cap_is_rejected(self):
        tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        tmp.close()
        await zep_batches.init_store(tmp.name)
        try:
            batch = await zep_batches.create_batch()
            with self.assertRaises(BatchTooLargeError):
                await zep_batches.add_items(
                    batch.batch_id,
                    [{"type": "graph_episode", "data": "x"}] * 3,
                    max_items=2,
                )
        finally:
            await zep_batches.close_store()
            await asyncio.sleep(0)
            os.unlink(tmp.name)

    async def test_memory_rejects_oversized_message(self):
        body = AddMemoryRequest(
            messages=[Message(role="user", content="x" * (MAX_DATA_SIZE + 1))]
        )
        with self.assertRaises(HTTPException) as caught:
            await memory_router.add_memory(
                "s1", body=body, request=SimpleNamespace(), db=_FakeDB()
            )
        self.assertEqual(caught.exception.status_code, 422)

    async def test_engine_message_writer_rejects_oversized_body(self):
        with self.assertRaises(ValueError):
            await add_message_to_graph(
                SimpleNamespace(),
                "s1",
                {"role": "user", "content": "x" * (MAX_DATA_SIZE + 1)},
            )

    async def test_unsupported_batch_item_type_is_marked_failed(self):
        tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        tmp.close()
        await zep_batches.init_store(tmp.name)
        try:
            batch = await zep_batches.create_batch()
            await zep_batches.add_items(
                batch.batch_id, [{"type": "graph_thread", "data": "x"}]
            )
            with patch.object(
                batches_router, "enqueue_or_429", new=AsyncMock()
            ) as enqueue:
                summary = await batches_router.batch_process(batch.batch_id)

            enqueue.assert_not_awaited()
            detail = (await zep_batches.get_items(batch.batch_id))[0].detail
            self.assertEqual(detail["status"], ITEM_FAILED)
            self.assertEqual(summary["status"], "partial")
        finally:
            await zep_batches.close_store()
            await asyncio.sleep(0)
            os.unlink(tmp.name)

    async def test_recovery_resumes_queued_items_of_a_processing_batch(self):
        tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        tmp.close()
        queue = IngestQueue(
            db_path=tmp.name,
            graphiti=SimpleNamespace(),
            concurrency=1,
            poll_interval=0.01,
            max_pending=10,
            max_attempts=1,
            retry_backoff_seconds=0.0,
        )
        await queue.start()
        await zep_batches.init_store(tmp.name)
        try:
            batch = await zep_batches.create_batch()
            await zep_batches.add_items(
                batch.batch_id, [{"type": "graph_episode", "data": "x"}]
            )
            await zep_batches.mark_batch_processing(batch.batch_id)

            resumable = await zep_batches.recover_orphaned_items()

            self.assertEqual(len(resumable), 1)
            self.assertEqual(resumable[0][0], batch.batch_id)
        finally:
            await zep_batches.close_store()
            await queue.stop(grace_seconds=0)
            await asyncio.sleep(0)
            os.unlink(tmp.name)

    async def test_recovery_enqueue_error_does_not_abort_startup(self):
        tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        tmp.close()
        queue = IngestQueue(
            db_path=tmp.name,
            graphiti=SimpleNamespace(),
            concurrency=1,
            poll_interval=0.01,
            max_pending=10,
            max_attempts=1,
            retry_backoff_seconds=0.0,
        )
        await queue.start()
        await zep_batches.init_store(tmp.name)
        try:
            batch = await zep_batches.create_batch()
            await zep_batches.add_items(
                batch.batch_id, [{"type": "graph_episode", "data": "x"}]
            )
            await zep_batches.mark_batch_processing(batch.batch_id)

            async def failing(**kwargs):
                raise RuntimeError("database unavailable")

            resumed = await zep_batches.resume_orphaned_items(
                failing, kind="batch_item"
            )

            self.assertEqual(resumed, 0)
            detail = (await zep_batches.get_items(batch.batch_id))[0].detail
            self.assertEqual(detail["status"], "queued")
        finally:
            await zep_batches.close_store()
            await queue.stop(grace_seconds=0)
            await asyncio.sleep(0)
            os.unlink(tmp.name)

    async def test_deleting_an_episode_marks_the_succeeded_batch_item_cancelled(self):
        tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        tmp.close()
        await zep_batches.init_store(tmp.name)
        try:
            batch = await zep_batches.create_batch()
            created = await zep_batches.add_items(
                batch.batch_id, [{"type": "graph_episode", "data": "x"}]
            )
            item_id = created[0]["item_id"]
            await zep_batches.mark_item_processing(batch.batch_id, item_id)
            await zep_batches.mark_item_succeeded(batch.batch_id, item_id, "real-ep")

            self.assertTrue(
                await zep_batches.mark_item_deleted(batch.batch_id, item_id)
            )
            detail = await zep_batches.get_item(batch.batch_id, item_id)
            self.assertEqual(detail["status"], "cancelled")
            self.assertEqual(detail["error"], {"message": "Episode deleted"})
        finally:
            await zep_batches.close_store()
            await asyncio.sleep(0)
            os.unlink(tmp.name)

    async def test_recovery_marks_item_failed_when_job_already_failed(self):
        await self._check_failed_orphan(retry_process=False)

    async def test_process_marks_item_failed_when_job_already_failed(self):
        await self._check_failed_orphan(retry_process=True)

    async def _check_failed_orphan(self, *, retry_process: bool):
        tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        tmp.close()
        queue = IngestQueue(
            db_path=tmp.name,
            graphiti=SimpleNamespace(),
            concurrency=1,
            poll_interval=0.01,
            max_pending=10,
            max_attempts=1,
            retry_backoff_seconds=0.0,
        )
        await queue.start()
        await zep_batches.init_store(tmp.name)
        try:
            batch = await zep_batches.create_batch()
            created = await zep_batches.add_items(
                batch.batch_id, [{"type": "graph_episode", "data": "x"}]
            )
            item_id = created[0]["item_id"]
            placeholder = created[0]["episode_uuid"]
            await zep_batches.mark_batch_processing(batch.batch_id)
            await zep_batches.mark_item_processing(batch.batch_id, item_id)
            cursor = await queue._conn.execute(
                "INSERT INTO ingest_jobs (graph_id, kind, payload, status, "
                "max_attempts, episode_uuids, created_at, finished_at, last_error) "
                "VALUES ('g1', 'batch_item', '{}', 'failed', 1, ?, ?, ?, 'boom')",
                (f'["{placeholder}"]', now_iso(), now_iso()),
            )
            job_id = cursor.lastrowid
            await cursor.close()
            await queue._conn.execute(
                "INSERT INTO ingest_job_episodes (episode_uuid, job_id, done, "
                "cancelled, result_uuid, created_at) VALUES (?, ?, 0, 0, NULL, ?)",
                (placeholder, job_id, now_iso()),
            )
            await queue._conn.commit()

            if retry_process:
                with patch.object(
                    batches_router, "enqueue_or_429", new=AsyncMock()
                ) as enqueue:
                    await batches_router.batch_process(batch.batch_id)
                enqueue.assert_not_awaited()
            else:
                self.assertEqual(await zep_batches.recover_orphaned_items(), [])
            detail = await zep_batches.get_item(batch.batch_id, item_id)
            self.assertEqual(detail["status"], ITEM_FAILED)
            self.assertEqual(detail["error"], {"message": "boom"})
        finally:
            await zep_batches.close_store()
            await queue.stop(grace_seconds=0)
            await asyncio.sleep(0)
            os.unlink(tmp.name)

    async def test_process_requeues_processing_item_without_live_job(self):
        tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        tmp.close()
        queue = IngestQueue(
            db_path=tmp.name,
            graphiti=SimpleNamespace(),
            concurrency=1,
            poll_interval=0.01,
            max_pending=10,
            max_attempts=1,
            retry_backoff_seconds=0.0,
        )
        await queue.start()
        await zep_batches.init_store(tmp.name)
        try:
            batch = await zep_batches.create_batch()
            created = await zep_batches.add_items(
                batch.batch_id, [{"type": "graph_episode", "data": "x"}]
            )
            await zep_batches.mark_batch_processing(batch.batch_id)
            await zep_batches.mark_item_processing(
                batch.batch_id, created[0]["item_id"]
            )

            with patch.object(
                batches_router, "enqueue_or_429", new=AsyncMock(return_value=1)
            ) as enqueue:
                await batches_router.batch_process(batch.batch_id)

            enqueue.assert_awaited_once()
            detail = await zep_batches.get_item(
                batch.batch_id, created[0]["item_id"]
            )
            self.assertEqual(detail["status"], "processing")
        finally:
            await zep_batches.close_store()
            await queue.stop(grace_seconds=0)
            await asyncio.sleep(0)
            os.unlink(tmp.name)

    async def test_batch_items_reject_non_string_identifiers(self):
        with self.assertRaises(Exception):
            BatchItemsRequest(
                items=[{"type": "graph_episode", "graph_id": {"nested": 1}}]
            )

    async def test_poll_after_job_cleanup_returns_real_episode(self):
        queued = EpisodeJobStatus(
            status=STATUS_DONE,
            error=None,
            result_uuid="real-1",
            episode=None,
            graph_id=None,
        )
        real = SimpleNamespace(
            uuid="real-1",
            name="name",
            content="content",
            source_description="desc",
            source="text",
            created_at=None,
            group_id="g1",
        )
        request = SimpleNamespace(
            app=SimpleNamespace(
                state=SimpleNamespace(graphiti=SimpleNamespace(driver=None))
            )
        )
        with patch.object(
            graph_router, "lookup_episode_job", new=AsyncMock(return_value=queued)
        ), patch.object(
            graph_router.EpisodicNode, "get_by_uuid", new=AsyncMock(return_value=real)
        ):
            response = await graph_router.get_episode_by_uuid("placeholder", request)

        self.assertEqual(response.uuid, "placeholder")
        self.assertEqual(response.content, "content")
        self.assertEqual(response.real_uuid, "real-1")

    async def test_cursor_is_clamped_to_sqlite_safe_range(self):
        self.assertEqual(clamp_cursor(2**63), MAX_LIST_CURSOR)

if __name__ == "__main__":
    unittest.main()
