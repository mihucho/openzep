import asyncio
import os
import tempfile
import unittest
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from fastapi import HTTPException

from engine.ingest_queue import EpisodeJobStatus, QueueFullError, STATUS_RUNNING

os.environ.setdefault("LLM_API_KEY", "test-key")
os.environ.setdefault("LLM_BASE_URL", "http://localhost:11111/v1")
os.environ.setdefault("LLM_MODEL", "test-model")

from graphiti_core.nodes import EpisodeType
from graphiti_core.utils.bulk_utils import RawEpisode

from engine import zep_batches
from engine.bulk_ingest import MAX_BULK_RETRIES, BulkIngestRequest, add_episode_bulk_resilient
from engine.data_ingestion import MAX_DATA_SIZE
from models.graph import GraphAddBatchRequest
from routers import graph as graph_router
from routers.batches import (
    batch_add_items,
    batch_create,
    batch_get,
    batch_list,
    batch_list_items,
    batch_process,
)
from routers import facts as facts_router
from routers.graph import _list_all_graphs
from models.graph import BatchCreateRequest, BatchItemsRequest


def _raw_episode(name: str) -> RawEpisode:
    return RawEpisode(
        name=name,
        content=f"{name} content",
        source_description="test",
        source=EpisodeType.text,
        reference_time=datetime(2026, 3, 16, 12, 0, tzinfo=timezone.utc),
    )


class GraphRouterTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        self._tmp.close()
        self.db_path = self._tmp.name
        await zep_batches.init_store(self.db_path)

    async def asyncTearDown(self):
        await zep_batches.close_store()
        await asyncio.sleep(0)
        os.unlink(self.db_path)

    async def test_zep_batch_lifecycle(self):
        batch = await batch_create(BatchCreateRequest(metadata={"test": True}))
        batch_id = batch["batch_id"]
        added = await batch_add_items(
            batch_id,
            BatchItemsRequest(items=[{
                "type": "graph_episode", "graph_id": "graph-test", "data": "hello"
            }]),
        )
        self.assertEqual(len(added), 1)
        self.assertEqual((await batch_get(batch_id))["item_count"], 1)
        listed = await batch_list_items(batch_id)
        self.assertEqual(len(listed["items"]), 1)
        self.assertEqual(listed["items"][0]["status"], "queued")

    async def test_batch_item_over_max_size_is_rejected_with_422(self):
        batch = await batch_create()
        too_big = "x" * (MAX_DATA_SIZE + 1)

        with self.assertRaises(HTTPException) as caught:
            await batch_add_items(
                batch["batch_id"],
                BatchItemsRequest(
                    items=[
                        {
                            "type": "graph_episode",
                            "graph_id": "graph-test",
                            "data": too_big,
                        }
                    ]
                ),
            )

        self.assertEqual(caught.exception.status_code, 422)
        self.assertEqual((await batch_get(batch["batch_id"]))["item_count"], 0)

    async def test_batch_pagination_is_clamped(self):
        await batch_create()
        result = await batch_list(limit=-5, cursor=-10)
        self.assertEqual(len(result["batches"]), 1)

    async def test_zep_batch_processes_graph_episode(self):
        batch = await batch_create()
        batch_id = batch["batch_id"]
        await batch_add_items(
            batch_id,
            BatchItemsRequest(items=[{
                "type": "graph_episode", "graph_id": "graph-test", "data": "hello"
            }]),
        )
        with patch("routers.queue_http.enqueue_job", new=AsyncMock(return_value=1)) as enqueue:
            summary = await batch_process(batch_id)

        # Writes are queued, not executed inline: one job per item.
        enqueue.assert_awaited_once()
        self.assertEqual(enqueue.await_args.kwargs["kind"], "batch_item")
        self.assertEqual(enqueue.await_args.kwargs["graph_id"], "graph-test")
        self.assertEqual(summary["status"], "processing")
    async def test_graph_batch_enqueues_all_chunks_together(self):
        body = graph_router.GraphAddBatchRequest(
            graph_id="graph-test",
            episodes=[{"data": f"episode {index}"} for index in range(60)],
        )
        with (
            patch.object(graph_router.settings, "graph_bulk_chunk_size", 50),
            patch("routers.queue_http.enqueue_jobs", new_callable=AsyncMock) as enqueue,
        ):
            response = await graph_router.graph_add_batch(body)

        enqueue.assert_awaited_once()
        (jobs,) = enqueue.await_args.args
        self.assertEqual([len(job.episode_uuids) for job in jobs], [50, 10])
        uuids = []
        for job in jobs:
            self.assertEqual(job.graph_id, "graph-test")
            self.assertEqual(job.payload["mode"], "bulk")
            self.assertEqual(job.episode_uuids, [episode["uuid"] for episode in job.payload["episodes"]])
            uuids.extend(job.episode_uuids)
        self.assertEqual(len(set(uuids)), 60)
        self.assertEqual(uuids, [item["uuid_"] for item in response])
        self.assertTrue(all(item["processed"] is False for item in response))

    async def test_bulk_surfaces_rate_limit_after_retries(self):
        graphiti = AsyncMock()
        graphiti.add_episode_bulk.side_effect = RuntimeError("429 rate limit exceeded")
        body = GraphAddBatchRequest(graph_id="graph-test", episodes=[])
        raw_episodes = [_raw_episode("ep1"), _raw_episode("ep2")]

        with patch("engine.bulk_ingest.asyncio.sleep", new=AsyncMock()):
            request = BulkIngestRequest(graphiti=graphiti, body=body, ontology=None)
            with self.assertRaisesRegex(RuntimeError, "429"):
                await add_episode_bulk_resilient(request, raw_episodes)

        self.assertEqual(graphiti.add_episode_bulk.await_count, MAX_BULK_RETRIES)
        graphiti.add_episode.assert_not_awaited()

    async def test_bulk_fallback_uses_single_episode_write_for_last_item(self):
        graphiti = AsyncMock()
        graphiti.add_episode_bulk.side_effect = ValueError("bulk failed")
        body = GraphAddBatchRequest(graph_id="graph-test", episodes=[])
        raw_episodes = [_raw_episode("ep1")]

        with patch("engine.bulk_ingest.asyncio.sleep", new=AsyncMock()):
            request = BulkIngestRequest(graphiti=graphiti, body=body, ontology=None)
            await add_episode_bulk_resilient(request, raw_episodes)

        graphiti.add_episode_bulk.assert_awaited_once()
        graphiti.add_episode.assert_awaited_once()
        self.assertEqual(graphiti.add_episode.await_args.kwargs["name"], "ep1")

    async def test_bulk_partial_progress_keeps_written_episodes(self):
        graphiti = AsyncMock()
        graphiti.add_episode_bulk.side_effect = ValueError("bulk failed")

        async def single_episode(**kwargs):
            if kwargs["name"] == "ep2":
                raise RuntimeError("429 rate limit exceeded")

        graphiti.add_episode.side_effect = single_episode
        body = GraphAddBatchRequest(graph_id="graph-test", episodes=[])
        request = BulkIngestRequest(graphiti=graphiti, body=body, ontology=None)
        written: list[str] = []

        async def on_done(raw_episode, real_uuid):
            written.append(raw_episode.name)

        with patch("engine.bulk_ingest.asyncio.sleep", new=AsyncMock()):
            with self.assertRaises(RuntimeError):
                await add_episode_bulk_resilient(
                    request,
                    [_raw_episode("ep1"), _raw_episode("ep2")],
                    on_episode_done=on_done,
                )

        # ep1 landed before ep2 exhausted its retries; the caller must be able
        # to persist that partial success for the next job attempt.
        self.assertEqual(written, ["ep1"])

    async def test_delete_running_episode_is_refused_with_409(self):
        queued = EpisodeJobStatus(
            status=STATUS_RUNNING,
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
            graph_router, "cancel_episode_job", new=AsyncMock()
        ) as cancel:
            with self.assertRaises(HTTPException) as caught:
                await graph_router.delete_episode_by_uuid_route(
                    "ep-1", SimpleNamespace()
                )

        self.assertEqual(caught.exception.status_code, 409)
        cancel.assert_not_awaited()

    async def test_delete_fact_runs_under_mutation_slot(self):
        entered: list[str | None] = []

        @asynccontextmanager
        async def fake_slot(*, cancel_graph: str | None = None):
            entered.append(cancel_graph)
            yield

        with patch.object(facts_router, "mutation_slot", new=fake_slot), patch.object(
            facts_router, "delete_fact_by_uuid", new=AsyncMock(return_value=True)
        ), patch.object(
            facts_router, "get_graphiti", return_value=SimpleNamespace()
        ):
            result = await facts_router.delete_fact("fact-1", SimpleNamespace())

        self.assertEqual(result, {"message": "Fact deleted"})
        # A fact delete must NOT cancel unrelated pending writes for the graph.
        self.assertEqual(entered, [None])

    async def test_bulk_exhaustion_raises_instead_of_reporting_success(self):
        graphiti = AsyncMock()
        graphiti.add_episode_bulk.side_effect = RuntimeError("boom")
        graphiti.add_episode.side_effect = RuntimeError("boom")
        body = GraphAddBatchRequest(graph_id="graph-test", episodes=[])
        request = BulkIngestRequest(graphiti=graphiti, body=body, ontology=None)

        with patch("engine.bulk_ingest.asyncio.sleep", new=AsyncMock()):
            with self.assertRaises(RuntimeError):
                await add_episode_bulk_resilient(request, [_raw_episode("ep1")])

    async def test_batch_process_retries_only_unsubmitted_items(self):
        batch = await batch_create()
        batch_id = batch["batch_id"]
        await batch_add_items(
            batch_id,
            BatchItemsRequest(items=[
                {"type": "graph_episode", "graph_id": "g1", "data": "first"},
                {"type": "graph_episode", "graph_id": "g1", "data": "second"},
            ]),
        )
        calls = []

        async def enqueue(**kwargs):
            calls.append(kwargs)
            if len(calls) == 2:
                raise QueueFullError("backlog full")
            return len(calls)

        with patch("routers.queue_http.enqueue_job", new=enqueue):
            with self.assertRaises(HTTPException) as caught:
                await batch_process(batch_id)

        self.assertEqual(caught.exception.status_code, 429)
        statuses = [
            record.detail["status"] for record in await zep_batches.get_items(batch_id)
        ]
        self.assertEqual(statuses, ["processing", "queued"])

        async def enqueue_ok(**kwargs):
            calls.append(kwargs)
            return len(calls)

        with patch("routers.queue_http.enqueue_job", new=enqueue_ok):
            summary = await batch_process(batch_id)

        self.assertEqual(summary["status"], "processing")
        self.assertEqual(len(calls), 3)
        statuses = [
            record.detail["status"] for record in await zep_batches.get_items(batch_id)
        ]
        self.assertEqual(statuses, ["processing", "processing"])

    async def test_list_all_aggregates_by_group_id_in_single_db(self):
        """#12: all graphs share one Neo4j DB partitioned by group_id, so
        list-all aggregates via GROUP BY n.group_id — not SHOW DATABASES."""
        # node aggregation: two groups with counts + earliest created_at
        node_rows = [
            {"gid": "graphA", "c": 5, "t": datetime(2026, 6, 1, tzinfo=timezone.utc)},
            {"gid": "graphB", "c": 2, "t": datetime(2026, 5, 1, tzinfo=timezone.utc)},
        ]
        # edge aggregation: graphA has 3 edges; graphC has edges but no Entity nodes yet
        edge_rows = [
            {"gid": "graphA", "c": 3},
            {"gid": "graphC", "c": 4},
        ]

        def _result(rows):
            return SimpleNamespace(records=[SimpleNamespace(**row) for row in rows])

        async def execute_query(query, **kwargs):
            if "MATCH (n:Entity)" in query:
                return _result(node_rows)
            return _result(edge_rows)

        driver = SimpleNamespace(execute_query=AsyncMock(side_effect=execute_query))

        response = await _list_all_graphs(driver, limit=10, offset=0)

        # union of node groups + edge-only groups
        self.assertEqual(response.total_count, 3)
        by_id = {g.graph_id: g for g in response.graphs}

        self.assertEqual(by_id["graphA"].node_count, 5)
        self.assertEqual(by_id["graphA"].edge_count, 3)
        self.assertEqual(by_id["graphB"].node_count, 2)
        self.assertEqual(by_id["graphB"].edge_count, 0)
        # graphC appears via edges only, zero nodes
        self.assertEqual(by_id["graphC"].node_count, 0)
        self.assertEqual(by_id["graphC"].edge_count, 4)

        # newest first (graphA 2026-06 > graphB 2026-05 > graphC no created_at)
        order = [g.graph_id for g in response.graphs]
        self.assertEqual(order, ["graphA", "graphB", "graphC"])
        self.assertEqual(response.limit, 10)
        self.assertEqual(response.offset, 0)
        # driver.execute_query called exactly twice (nodes + edges), no N+1
        self.assertEqual(driver.execute_query.await_count, 2)

    async def test_list_all_accepts_falkordb_query_results(self):
        driver = SimpleNamespace(
            execute_query=AsyncMock(side_effect=[
                ([{"gid": "g1", "c": 2, "t": None}], ["gid", "c", "t"], None),
                ([{"gid": "g1", "c": 1}], ["gid", "c"], None),
            ])
        )
        response = await _list_all_graphs(driver, limit=10, offset=0)
        self.assertEqual(response.total_count, 1)
        self.assertEqual(response.graphs[0].node_count, 2)
        self.assertEqual(response.graphs[0].edge_count, 1)

    async def test_list_all_pagination_applies_after_global_sort(self):
        node_rows = [
            {"gid": f"g{i}", "c": 1, "t": datetime(2026, 1, i + 1, tzinfo=timezone.utc)}
            for i in range(5)
        ]

        async def execute_query(query, **kwargs):
            if "MATCH (n:Entity)" in query:
                return SimpleNamespace(records=[SimpleNamespace(**r) for r in node_rows])
            return SimpleNamespace(records=[])

        driver = SimpleNamespace(execute_query=AsyncMock(side_effect=execute_query))

        page1 = await _list_all_graphs(driver, limit=2, offset=0)
        page2 = await _list_all_graphs(driver, limit=2, offset=2)

        # total is full set, but each page is sliced
        self.assertEqual(page1.total_count, 5)
        self.assertEqual(len(page1.graphs), 2)
        # newest (g4, 2026-01-05) first
        self.assertEqual([g.graph_id for g in page1.graphs], ["g4", "g3"])
        self.assertEqual([g.graph_id for g in page2.graphs], ["g2", "g1"])


if __name__ == "__main__":
    unittest.main()
