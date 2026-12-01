from datetime import datetime
from typing import Any

from pydantic import BaseModel, field_validator, model_validator

# Pagination bounds shared by the list/search endpoints. Every route clamps the
# value into this window instead of rejecting it, so request models and raw
# query parameters follow the same policy.
MIN_LIST_LIMIT = 1
MAX_LIST_LIMIT = 1000
# SQLite binds OFFSET as a signed 64-bit integer; a larger Python int raises
# OverflowError. A huge offset is meaningless, so clamp it.
MAX_LIST_CURSOR = 2_147_483_647


def clamp_list_limit(limit: int) -> int:
    """Clamp a raw list/search limit into the shared pagination window."""
    return max(MIN_LIST_LIMIT, min(limit, MAX_LIST_LIMIT))


def clamp_cursor(cursor: int) -> int:
    """Clamp a raw pagination cursor into a non-negative, SQLite-safe offset."""
    return min(max(0, cursor), MAX_LIST_CURSOR)


class GraphAddRequest(BaseModel):
    data: str
    type: str = "text"
    graph_id: str
    source_description: str = "user"
    created_at: datetime | None = None
    user_id: str | None = None


class GraphCreateRequest(BaseModel):
    name: str | None = None
    graph_id: str | None = None


class GraphResponse(BaseModel):
    graph_id: str
    name: str
    created_at: datetime | None = None


class NodeListByGraphRequest(BaseModel):
    limit: int = 100
    uuid_cursor: str | None = None


class EdgeListByGraphRequest(BaseModel):
    limit: int = 100
    uuid_cursor: str | None = None


class EpisodeResponse(BaseModel):
    uuid: str
    name: str
    content: str
    source_description: str = ""
    source: str = "message"
    created_at: datetime | None = None
    group_id: str = ""
    processed: bool = True
    # Populated when a queued ingestion job failed for this episode.
    error: str | None = None
    # Real Neo4j uuid when ``uuid`` is a placeholder handed out at enqueue time.
    real_uuid: str | None = None


class EntityTypesRequest(BaseModel):
    entity_types: list[Any] | None = None
    edge_types: list[Any] | None = None
    graph_ids: list[str] | None = None
    user_ids: list[str] | None = None


class GraphSearchRequest(BaseModel):
    query: str
    graph_id: str | None = None
    user_id: str | None = None
    session_id: str | None = None
    limit: int = 10
    min_score: float = 0.0
    scope: str | None = "edges"
    reranker: str | None = None
    min_fact_rating: float | None = None
    search_filters: dict | None = None


class GraphSearchResult(BaseModel):
    uuid: str
    fact: str
    score: float | None = None
    metadata: dict[str, Any] = {}


# ── Node models ───────────────────────────────────────────────────────────────

class NodeResponse(BaseModel):
    uuid: str
    name: str
    group_id: str
    summary: str = ""
    labels: list[str] = []
    attributes: dict[str, Any] = {}
    created_at: datetime | None = None
    source_description: str | None = None


class NodeListResponse(BaseModel):
    nodes: list[NodeResponse] = []
    total_count: int = 0


# ── Edge models ───────────────────────────────────────────────────────────────

class EdgeResponse(BaseModel):
    uuid: str
    name: str
    group_id: str
    fact: str = ""
    source_node_uuid: str
    target_node_uuid: str
    created_at: datetime | None = None
    expired_at: datetime | None = None
    valid_at: datetime | None = None
    invalid_at: datetime | None = None
    episodes: list[str] = []
    attributes: dict[str, Any] = {}
    source_description: str | None = None


class EdgeListResponse(BaseModel):
    edges: list[EdgeResponse] = []
    total_count: int = 0


class GraphSearchResponse(BaseModel):
    results: list[GraphSearchResult] = []
    edges: list[EdgeResponse] = []
    nodes: list[NodeResponse] = []
    episodes: list[EpisodeResponse] = []
    facts: list[str] = []


class AddFactTripleRequest(BaseModel):
    fact: str
    fact_name: str
    source_node_name: str
    target_node_name: str
    graph_id: str | None = None
    user_id: str | None = None
    created_at: datetime | None = None
    valid_at: datetime | None = None
    invalid_at: datetime | None = None
    expired_at: datetime | None = None
    fact_uuid: str | None = None
    source_node_uuid: str | None = None
    target_node_uuid: str | None = None
    source_node_summary: str | None = None
    target_node_summary: str | None = None

    @model_validator(mode="after")
    def require_graph_or_user(self):
        """Ensure the triple has a graph group before dispatching the write."""
        if not (self.graph_id or self.user_id):
            raise ValueError("graph_id or user_id is required")
        return self


class AddTripleResponse(BaseModel):
    edge: EdgeResponse
    source_node: NodeResponse
    target_node: NodeResponse


class NodePatchRequest(BaseModel):
    name: str | None = None
    summary: str | None = None
    labels: list[str] | None = None
    attributes: dict[str, Any] | None = None


# ── Batch episode add ─────────────────────────────────────────────────────────

class EpisodeBatchItem(BaseModel):
    data: str | None = None
    type: str = "text"
    source_description: str = "batch"
    created_at: datetime | None = None
    # legacy fields kept for backward compat
    name: str | None = None
    content: str | None = None
    source: str = "message"
    reference_time: datetime | None = None
    uuid: str | None = None

    @property
    def effective_content(self) -> str:
        return self.data or self.content or ""


class GraphAddBatchRequest(BaseModel):
    graph_id: str
    user_id: str | None = None
    episodes: list[EpisodeBatchItem]


class GraphAddBatchResponse(BaseModel):
    added: int
    graph_id: str


class BatchCreateRequest(BaseModel):
    ignore_roles: list[str] | None = None
    metadata: dict[str, Any] | None = None


class BatchItemsRequest(BaseModel):
    items: list[dict[str, Any]]

    @field_validator("items")
    @classmethod
    def _validate_items(cls, items: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Reject items that cannot be represented as an episode body.

        Every item must be an object, and the string fields the store/queue pass
        to SQLite or graphiti must actually be strings (or null). This keeps a
        malformed item from turning into a 500 at parameter binding time.
        """
        string_fields = (
            "data",
            "content",
            "type",
            "graph_id",
            "thread_id",
            "user_id",
            "data_type",
            "source_description",
            "created_at",
        )
        for index, item in enumerate(items):
            for key in string_fields:
                value = item.get(key)
                if value is not None and not isinstance(value, str):
                    raise ValueError(f"item {index}: {key} must be a string")
        return items


# ── Graph statistics ──────────────────────────────────────────────────────────

class GraphStatisticsResponse(BaseModel):
    graph_id: str
    node_count: int
    edge_count: int
    episode_count: int


# ── Graph listing (issue #12: /api/v2/graph/list-all) ─────────────────────────

class GraphListItem(BaseModel):
    graph_id: str
    name: str
    node_count: int = 0
    edge_count: int = 0
    created_at: datetime | None = None


class GraphListResponse(BaseModel):
    graphs: list[GraphListItem]
    total_count: int
    limit: int
    offset: int
