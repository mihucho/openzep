"""Check graph response contracts with zep-cloud 3.13.0.

Install the optional SDK with `uv pip install -r requirements-dev.txt`.
"""

import json
from datetime import datetime, timezone

import pytest

from models.graph import (
    AddTripleResponse,
    EdgeResponse,
    EpisodeResponse,
    GraphSearchResponse,
    NodeResponse,
)

CREATED_AT = datetime(2025, 1, 1, tzinfo=timezone.utc)
WIRE_CREATED_AT = "2025-01-01T00:00:00Z"


@pytest.fixture(scope="module")
def sdk():
    pytest.importorskip("zep_cloud")
    from zep_cloud import types

    return types


def _parse_response(response, sdk_type):
    # Use the SDK's HTTP response parser so its wire aliases are applied.
    from zep_cloud.core.pydantic_utilities import parse_obj_as

    return parse_obj_as(type_=sdk_type, object_=json.loads(response.model_dump_json()))


@pytest.fixture
def node():
    return NodeResponse(
        uuid="node-1",
        name="Alice",
        group_id="graph-1",
        summary="A graph entity",
        created_at=CREATED_AT,
        source_description="Source document",
    )


@pytest.fixture
def edge(node):
    return EdgeResponse(
        uuid="edge-1",
        name="KNOWS",
        group_id=node.group_id,
        fact="Alice knows Bob",
        source_node_uuid=node.uuid,
        target_node_uuid="node-2",
        created_at=CREATED_AT,
        source_description=node.source_description,
    )


def test_graph_search_results(sdk, node, edge):
    response = GraphSearchResponse(edges=[edge], nodes=[node], facts=[edge.fact])
    parsed = _parse_response(response, sdk.GraphSearchResults)

    assert parsed.edges[0].uuid_ == edge.uuid
    assert parsed.edges[0].created_at == WIRE_CREATED_AT
    assert parsed.edges[0].source_node_uuid == node.uuid
    assert parsed.edges[0].source_description == edge.source_description
    assert parsed.nodes[0].uuid_ == node.uuid
    assert parsed.nodes[0].source_description == node.source_description
    assert parsed.facts == [edge.fact]


def test_add_triple_response(sdk, node, edge):
    target = node.model_copy(update={"uuid": edge.target_node_uuid, "name": "Bob"})
    response = AddTripleResponse(edge=edge, source_node=node, target_node=target)
    parsed = _parse_response(response, sdk.AddTripleResponse)

    assert parsed.edge.uuid_ == edge.uuid
    assert parsed.source_node.uuid_ == node.uuid
    assert parsed.target_node.uuid_ == target.uuid


@pytest.mark.parametrize(
    ("status", "processed", "error"),
    [
        ("done", True, None),
        ("failed", False, "Ingest failed"),
        ("cancelled", False, "Episode cancelled"),
    ],
)
def test_episode_response(sdk, status, processed, error):
    response = EpisodeResponse(
        uuid=f"episode-{status}",
        name="Document",
        content="Alice knows Bob",
        source="text",
        created_at=CREATED_AT,
        processed=processed,
        error=error,
    )
    parsed = _parse_response(response, sdk.Episode)

    assert parsed.uuid_ == response.uuid
    assert parsed.processed is processed
    assert parsed.error == error


def test_entity_node_response(sdk, node):
    parsed = _parse_response(node, sdk.EntityNode)

    assert parsed.uuid_ == node.uuid
    assert parsed.name == node.name
    assert parsed.summary == node.summary
    assert parsed.created_at == WIRE_CREATED_AT


def test_entity_edge_response(sdk, edge):
    parsed = _parse_response(edge, sdk.EntityEdge)

    assert parsed.uuid_ == edge.uuid
    assert parsed.name == edge.name
    assert parsed.fact == edge.fact
    assert parsed.source_node_uuid == edge.source_node_uuid
    assert parsed.target_node_uuid == edge.target_node_uuid
    assert parsed.created_at == WIRE_CREATED_AT
