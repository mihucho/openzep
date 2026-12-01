import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from models.graph import GraphSearchRequest
from routers import graph


NOW = datetime(2026, 3, 1, tzinfo=timezone.utc)


@pytest.fixture
def search_graph(monkeypatch):
    edges = [
        graph.EntityEdge(
            uuid=uid, name="RELATES", fact=uid, group_id="g",
            source_node_uuid=source, target_node_uuid=target,
            episodes=episodes, created_at=NOW,
        )
        for uid, source, target, episodes in (
            ("first", "a", "b", ["e1", "e2"]),
            ("second", "b", "c", ["e1"]),
        )
    ]
    driver = object()
    backend = SimpleNamespace(driver=driver, search=AsyncMock(return_value=edges))
    monkeypatch.setattr(graph, "get_graphiti", lambda _: backend)

    async def get_episode(driver, uuid):
        return SimpleNamespace(
            uuid=uuid, name=uuid, content=uuid, created_at=NOW,
            source_description=f"source {uuid}", source="text", group_id="g",
        )

    async def get_node(driver, uuid):
        return SimpleNamespace(
            uuid=uuid, name=uuid, summary="", labels=["Entity"],
            attributes={}, created_at=NOW, group_id="g",
        )

    episodes = AsyncMock(side_effect=get_episode)
    nodes = AsyncMock(side_effect=get_node)
    monkeypatch.setattr(graph.EpisodicNode, "get_by_uuid", episodes)
    monkeypatch.setattr(graph.EntityNode, "get_by_uuid", nodes)
    monkeypatch.setattr(graph.settings, "graph_max_concurrent_reads", 1)
    return backend, episodes, nodes


def _search(**kwargs):
    async def run():
        async with asyncio.timeout(2):
            return await graph.graph_search(GraphSearchRequest(query="query", **kwargs), None)

    return asyncio.run(run()).model_dump(mode="json")


@pytest.mark.parametrize(("ids", "group_ids"), [
    ({"graph_id": "g", "user_id": "u", "session_id": "s"}, ["g"]),
    ({"user_id": "u", "session_id": "s"}, ["u"]),
    ({"session_id": "s"}, ["s"]),
    ({}, None),
])
def test_edge_search_contract(search_graph, ids, group_ids):
    backend, episodes, nodes = search_graph
    response = _search(**ids, scope="edges", reranker="rrf")
    backend.search.assert_awaited_once_with(query="query", group_ids=group_ids, num_results=10)
    assert response["facts"] == ["first", "second"]
    assert [item["uuid"] for item in response["results"]] == response["facts"]
    for edge in response["edges"]:
        assert {"uuid", "name", "fact", "source_node_uuid", "target_node_uuid"} <= edge.keys()
        assert isinstance(edge["created_at"], str)
        assert edge["source_description"] == "source e1"
    episodes.assert_awaited_once_with(backend.driver, "e1")
    nodes.assert_not_awaited()


def test_node_search_only_hydrates_unique_related_nodes(search_graph):
    _, episodes, nodes = search_graph
    response = _search(scope="nodes", limit=2)
    assert [node["uuid"] for node in response["nodes"]] == ["a", "b"]
    assert all("ExtractedEntity" in node["labels"] for node in response["nodes"])
    assert all(node["source_description"] == "source e1" for node in response["nodes"])
    assert response["edges"] == response["facts"] == []
    assert nodes.await_count == 2
    assert episodes.await_count == 1


def test_episode_search_hydrates_unique_referenced_episodes(search_graph):
    _, episodes, nodes = search_graph
    response = _search(scope="episodes", limit=2)
    assert [item["uuid"] for item in response["episodes"]] == ["e1", "e2"]
    assert episodes.await_count == 2
    nodes.assert_not_awaited()


def test_edge_search_filters_missing_timestamp_and_low_scores(search_graph):
    backend, episodes, _ = search_graph
    valid, invalid = backend.search.return_value
    invalid.created_at = None
    valid = valid.model_copy(update={"score": 0.5})
    backend.search.return_value = [invalid, valid]
    assert _search(limit=1)["facts"] == ["first"]
    episodes.reset_mock()
    assert _search(min_score=0.6)["edges"] == []
    episodes.assert_not_awaited()
