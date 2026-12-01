from contextlib import asynccontextmanager
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from graphiti_core.errors import EdgeNotFoundError, NodeNotFoundError

from deps import verify_api_key
from engine.ingest_queue import EpisodeJobStatus
from routers import graph


@pytest.fixture
def maintenance(monkeypatch):
    app = FastAPI()
    app.include_router(graph.router)
    app.dependency_overrides[verify_api_key] = lambda: None
    backend = SimpleNamespace(driver=object())
    app.state.graphiti = backend
    lock = SimpleNamespace(held=False, count=0)

    @asynccontextmanager
    async def mutation_slot():
        assert not lock.held
        lock.held = True
        lock.count += 1
        try:
            yield
        finally:
            lock.held = False

    monkeypatch.setattr(graph, "mutation_slot", mutation_slot)
    return TestClient(app), backend, lock


def test_add_fact_triple_returns_resolved_objects(maintenance):
    client, backend, lock = maintenance

    async def add_triplet(source, edge, target):
        assert lock.held
        assert source.uuid == edge.source_node_uuid == "source"
        assert target.uuid == edge.target_node_uuid
        assert edge.uuid == "edge"
        assert source.group_id == target.group_id == edge.group_id == "g"
        assert source.summary == "source summary"
        assert source.labels == ["Entity"]
        assert edge.name == "KNOWS" and edge.fact == "A knows B"
        assert edge.valid_at == datetime(2026, 3, 1, tzinfo=timezone.utc)
        return SimpleNamespace(
            nodes=[source.model_copy(update={"name": "Resolved A"}), target],
            edges=[edge.model_copy(update={"uuid": "resolved"})],
        )

    backend.add_triplet = AsyncMock(side_effect=add_triplet)
    body = {
        "fact": "A knows B", "fact_name": "KNOWS",
        "source_node_name": "A", "target_node_name": "B", "graph_id": "g",
        "source_node_uuid": "source", "fact_uuid": "edge",
        "source_node_summary": "source summary", "valid_at": "2026-03-01T00:00:00Z",
    }
    reply = client.post("/api/v2/graph/add-fact-triple", json=body)
    assert reply.status_code == 200
    data = reply.json()
    assert data["edge"]["uuid"] == "resolved"
    assert data["source_node"]["name"] == "Resolved A"
    assert data["target_node"]["uuid"] == data["edge"]["target_node_uuid"]
    assert isinstance(data["edge"]["created_at"], str)
    del body["graph_id"]
    assert client.post("/api/v2/graph/add-fact-triple", json=body).status_code == 422
    assert lock.count == 1


@pytest.mark.parametrize(("kind", "model", "missing"), [
    ("node", graph.EntityNode, NodeNotFoundError),
    ("edge", graph.EntityEdge, EdgeNotFoundError),
])
def test_delete_graph_object(maintenance, monkeypatch, kind, model, missing):
    client, backend, lock = maintenance

    async def delete(driver):
        assert lock.held and driver is backend.driver

    record = SimpleNamespace(delete=AsyncMock(side_effect=delete))
    lookup = AsyncMock(side_effect=[record, missing("x")])
    monkeypatch.setattr(model, "get_by_uuid", lookup)
    path = f"/api/v2/graph/{kind}/x"
    assert client.delete(path).status_code == 200
    assert client.delete(path).status_code == 404
    record.delete.assert_awaited_once_with(backend.driver)
    assert lock.count == 2


def test_patch_node_updates_only_supplied_fields(maintenance, monkeypatch):
    client, backend, lock = maintenance
    node = SimpleNamespace(
        uuid="x", name="original", summary="old", labels=["Entity"],
        attributes={"keep": True}, group_id="g", created_at=datetime.now(timezone.utc),
        name_embedding=None, load_name_embedding=AsyncMock(),
    )

    async def save(driver):
        assert lock.held and driver is backend.driver

    node.save = AsyncMock(side_effect=save)
    lookup = AsyncMock(side_effect=[node, node, node, NodeNotFoundError("x")])
    monkeypatch.setattr(graph.EntityNode, "get_by_uuid", lookup)
    path = "/api/v2/graph/node/x"
    result = client.patch(path, json={"summary": "new"})
    assert result.status_code == 200
    assert result.json()["summary"] == "new"
    assert result.json()["name"] == "original"
    assert result.json()["attributes"] == {"keep": True}
    assert client.patch(path, json={}).json() == result.json()
    assert client.patch(path).json() == result.json()
    assert client.patch(path, json={"name": "new"}).status_code == 404
    node.save.assert_awaited_once_with(backend.driver)
    node.load_name_embedding.assert_awaited_once_with(backend.driver)


@pytest.mark.parametrize("provider", [graph.GraphProvider.NEO4J, graph.GraphProvider.FALKORDB])
def test_patch_node_replaces_labels_and_refreshes_renamed_embedding(
    maintenance, monkeypatch, provider
):
    client, backend, _ = maintenance
    backend.driver = SimpleNamespace(provider=provider, execute_query=AsyncMock())
    backend.embedder = object()
    node = SimpleNamespace(
        uuid="x", name="original", summary="", labels=["Entity", "OldLabel"],
        attributes={}, group_id="g", created_at=datetime.now(timezone.utc),
        generate_name_embedding=AsyncMock(), save=AsyncMock(),
    )
    monkeypatch.setattr(graph.EntityNode, "get_by_uuid", AsyncMock(return_value=node))
    path = "/api/v2/graph/node/x"
    response = client.patch(path, json={"name": "new", "labels": ["NewLabel"]})
    assert response.status_code == 200
    assert response.json()["labels"] == ["NewLabel"]
    node.generate_name_embedding.assert_awaited_once_with(backend.embedder)
    node.save.assert_awaited_once_with(backend.driver)
    params = {"params": {"uuid": "x"}} if provider == graph.GraphProvider.NEO4J else {"uuid": "x"}
    backend.driver.execute_query.assert_awaited_once_with(
        "MATCH (n:Entity {uuid: $uuid}) REMOVE n:OldLabel", **params
    )
    assert client.patch(path, json={"labels": ["Invalid label"]}).status_code == 422
    node.save.assert_awaited_once()


@pytest.mark.parametrize(("status", "processed", "error"), [
    ("pending", False, None),
    ("running", False, None),
    ("failed", False, "failed to write"),
    ("cancelled", False, "Episode was cancelled"),
    ("done", True, None),
])
def test_episode_processed_reports_success_only(status, processed, error):
    queued = EpisodeJobStatus(status, "failed to write", None, None, "g")
    result = graph._queued_episode_response("x", queued, datetime.now(timezone.utc))
    assert result.processed is processed
    assert result.error == error
