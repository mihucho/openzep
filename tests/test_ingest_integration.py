import asyncio
import os
import tempfile
import unittest
from types import SimpleNamespace

from fastapi import HTTPException

os.environ.setdefault("LLM_API_KEY", "test-key")
os.environ.setdefault("LLM_BASE_URL", "http://localhost:11111/v1")
os.environ.setdefault("LLM_MODEL", "test-model")

from models.graph import GraphAddRequest, GraphAddBatchRequest, EpisodeBatchItem
from routers import graph as graph_router
from engine.ingest_queue import lookup_episode_job, queue_stats, start_queue, stop_queue


class _FakeGraphiti:
    def __init__(self):
        self.episodes: list[dict] = []
        self.removed: list[str] = []

    async def add_episode(self, **kwargs):
        self.episodes.append(kwargs)
        return SimpleNamespace(episode=SimpleNamespace(uuid=f"real-{len(self.episodes)}", name=kwargs["name"]))

    async def remove_episode(self, episode_uuid: str):
        self.removed.append(episode_uuid)


def _request(graphiti) -> SimpleNamespace:
    return SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(graphiti=graphiti)))


async def _drain(timeout: float = 5.0) -> dict:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        stats = await queue_stats()
        if stats["pending"] == 0 and stats["running"] == 0:
            return stats
        await asyncio.sleep(0.02)
    raise AssertionError(f"queue never drained: {await queue_stats()}")


class GraphIngestIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        self._tmp.close()
        self.graphiti = _FakeGraphiti()
        await start_queue(
            db_path=self._tmp.name,
            graphiti=self.graphiti,
            concurrency=1,
            poll_interval=0.01,
            max_pending=1000,
            max_attempts=2,
            retry_backoff_seconds=0.0,
            retryable=lambda exc: False,
        )

    async def asyncTearDown(self):
        await stop_queue(grace_seconds=0)
        await asyncio.sleep(0)
        os.unlink(self._tmp.name)

    async def test_graph_add_is_queued_then_reported_processed(self):
        response = await graph_router.graph_add(
            GraphAddRequest(data="hello world", type="text", graph_id="graph-1")
        )
        episode_uuid = response["uuid"]
        self.assertFalse(response["processed"])

        await _drain()

        self.assertEqual(len(self.graphiti.episodes), 1)
        self.assertEqual(self.graphiti.episodes[0]["episode_body"], "hello world")
        self.assertEqual(self.graphiti.episodes[0]["group_id"], "graph-1")

        episode = await graph_router.get_episode_by_uuid(episode_uuid, _request(self.graphiti))
        self.assertTrue(episode.processed)
        self.assertEqual(episode.content, "hello world")
        self.assertIsNone(episode.error)

    async def test_graph_batch_is_queued_as_one_bulk_job(self):
        response = await graph_router.graph_add_batch(
            GraphAddBatchRequest(
                graph_id="graph-2",
                episodes=[
                    EpisodeBatchItem(data="first"),
                    EpisodeBatchItem(data="second"),
                ],
            )
        )
        self.assertEqual(len(response), 2)

        stats = await _drain()
        self.assertEqual(stats["done"], 1)

        for item in response:
            episode = await graph_router.get_episode_by_uuid(item["uuid_"], _request(self.graphiti))
            self.assertTrue(episode.processed)
            self.assertIn(episode.content, {"first", "second"})

    async def test_delete_uses_the_real_uuid_mapped_from_the_placeholder(self):
        response = await graph_router.graph_add_batch(
            GraphAddBatchRequest(
                graph_id="graph-3",
                episodes=[EpisodeBatchItem(data="solo")],
            )
        )
        await _drain()

        placeholder = response[0]["uuid_"]
        queued = await lookup_episode_job(placeholder)
        self.assertIsNotNone(queued.result_uuid)
        real_uuid = queued.result_uuid

        await graph_router.delete_episode_by_uuid_route(
            placeholder, _request(self.graphiti)
        )
        self.assertEqual(self.graphiti.removed, [real_uuid])
        # The placeholder must stop reporting processed:true once the episode is gone.
        with self.assertRaises(HTTPException) as caught:
            await graph_router.get_episode_by_uuid(
                placeholder, _request(self.graphiti)
            )
        self.assertEqual(caught.exception.status_code, 404)

if __name__ == "__main__":
    unittest.main()
