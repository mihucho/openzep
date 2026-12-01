import logging
import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, Request
from graphiti_core.driver.driver import GraphProvider
from graphiti_core.edges import EntityEdge
from graphiti_core.errors import (
    EdgeNotFoundError,
    GroupsEdgesNotFoundError,
    GroupsNodesNotFoundError,
    NodeLabelValidationError,
    NodeNotFoundError,
)
from graphiti_core.helpers import validate_node_labels
from graphiti_core.nodes import EntityNode, EpisodicNode

from config import settings
from deps import get_graphiti, verify_api_key
from engine.data_ingestion import MAX_DATA_SIZE, parse_datetime
from engine.read_budget import read_budget as _read_budget
from engine.graphiti_engine import add_fact_triplet, delete_episode_by_uuid
from engine.ingest_payloads import EpisodeItem, EpisodesPayload
from engine.ingest_queue import (
    STATUS_CANCELLED,
    STATUS_DONE,
    STATUS_FAILED,
    STATUS_PENDING,
    STATUS_RUNNING,
    EpisodeJobStatus,
    EnqueueSpec,
    cancel_episode_job,
    forget_episode_job,
    lookup_episode_job,
    mutation_slot,
)
from engine.ingest_tasks import KIND_EPISODES
from models.graph import (
    AddFactTripleRequest,
    AddTripleResponse,
    EdgeListByGraphRequest,
    EdgeListResponse,
    EdgeResponse,
    EntityTypesRequest,
    EpisodeResponse,
    GraphAddBatchRequest,
    GraphAddBatchResponse,
    GraphAddRequest,
    GraphCreateRequest,
    GraphListItem,
    GraphListResponse,
    GraphResponse,
    GraphSearchRequest,
    GraphSearchResponse,
    GraphSearchResult,
    GraphStatisticsResponse,
    NodeListByGraphRequest,
    NodeListResponse,
    NodePatchRequest,
    NodeResponse,
    clamp_cursor,
    clamp_list_limit,
)
from ontology_registry import set_ontology as store_ontology
from routers.http_status import HTTP_CONFLICT, HTTP_NOT_FOUND, HTTP_UNPROCESSABLE
from routers.queue_http import enqueue_many_or_429, enqueue_or_429

router = APIRouter(prefix="/api/v2", tags=["graph"], dependencies=[Depends(verify_api_key)])
logger = logging.getLogger(__name__)

def _too_large(kind: str) -> HTTPException:
    """Build the 422 raised when one episode exceeds ``MAX_DATA_SIZE``."""
    return HTTPException(
        status_code=HTTP_UNPROCESSABLE,
        detail=(
            f"{kind} exceeds maximum size of {MAX_DATA_SIZE} characters. "
            "Please chunk large documents before ingestion."
        ),
    )


def _episode_payload(
    *,
    episode_uuid: str,
    name: str,
    content: str,
    source: str,
    source_description: str | None,
    reference_time: str,
) -> EpisodeItem:
    """Build the queue representation of one episode."""
    return EpisodeItem(
        uuid=episode_uuid,
        name=name,
        content=content,
        source=source,
        source_description=source_description,
        reference_time=reference_time,
    )


async def _queue_episodes(
    graph_id: str,
    user_id: str | None,
    episodes: list[EpisodeItem],
    *,
    mode: str,
) -> None:
    """Publish the placeholder UUIDs only after the queue commits the job."""
    if mode == "bulk":
        chunk_size = settings.graph_bulk_chunk_size
        jobs = []
        for start in range(0, len(episodes), chunk_size):
            chunk = episodes[start : start + chunk_size]
            jobs.append(EnqueueSpec(
                kind=KIND_EPISODES,
                graph_id=graph_id,
                payload=EpisodesPayload(
                    graph_id=graph_id, user_id=user_id, mode=mode, episodes=chunk
                ),
                episode_uuids=[episode["uuid"] for episode in chunk],
            ))
        await enqueue_many_or_429(jobs)
        return

    await enqueue_or_429(
        kind=KIND_EPISODES,
        graph_id=graph_id,
        payload=EpisodesPayload(
            graph_id=graph_id,
            user_id=user_id,
            mode=mode,
            episodes=episodes,
        ),
        episode_uuids=[episode["uuid"] for episode in episodes],
    )


# ── graph.add ─────────────────────────────────────────────────────────────────

@router.post("/graph")
async def graph_add(body: GraphAddRequest):
    """Queue one episode and return immediately.

    Same contract as Zep Cloud: the write is acknowledged with a placeholder uuid
    and executed by the bounded ingestion queue. Clients poll
    ``GET /api/v2/graph/episodes/{uuid}`` until ``processed`` is true.
    """
    if len(body.data) > MAX_DATA_SIZE:
        raise _too_large("Data")

    ref_time = body.created_at or datetime.now(timezone.utc)
    # The placeholder uuid identifies this episode while its job is pending.
    episode_uuid = str(uuid.uuid4())
    name = f"ep_{body.graph_id}_{ref_time.timestamp()}"
    episode = _episode_payload(
        episode_uuid=episode_uuid,
        name=name,
        content=body.data,
        source=body.type,
        source_description=body.source_description,
        reference_time=ref_time.isoformat(),
    )
    await _queue_episodes(body.graph_id, body.user_id, [episode], mode="single")

    return {
        "uuid": episode_uuid,
        "name": name,
        "graph_id": body.graph_id,
        "content": body.data,
        "created_at": ref_time.isoformat(),
        "processed": False,
    }


# ── graph.add_batch ───────────────────────────────────────────────────────────

@router.post("/graph-batch")
async def graph_add_batch(body: GraphAddBatchRequest):
    """Split the batch into ordered jobs of up to GRAPH_BULK_CHUNK_SIZE episodes.

    Enqueue all jobs atomically and return the same placeholder UUIDs used in
    the jobs. Return HTTP 429 for the entire batch if any chunk exceeds the
    available queue budget.
    """
    if len(body.episodes) > settings.graph_max_batch_size:
        raise HTTPException(
            status_code=HTTP_UNPROCESSABLE,
            detail=(
                f"Batch contains {len(body.episodes)} episodes; the configured "
                f"maximum is {settings.graph_max_batch_size}. Split the request."
            ),
        )
    now = datetime.now(timezone.utc)
    episodes: list[EpisodeItem] = []
    for index, ep in enumerate(body.episodes):
        content = ep.effective_content
        if len(content) > MAX_DATA_SIZE:
            raise _too_large(f"Episode {index}")
        episodes.append(
            _episode_payload(
                episode_uuid=str(uuid.uuid4()),
                name=ep.name or f"ep_{body.graph_id}_{index}",
                content=content,
                source=ep.type,
                source_description=ep.source_description,
                reference_time=(ep.created_at or ep.reference_time or now).isoformat(),
            )
        )

    if episodes:
        await _queue_episodes(body.graph_id, body.user_id, episodes, mode="bulk")

    return [
        {
            "uuid_": ep["uuid"],
            "content": ep["content"],
            "created_at": now.isoformat(),
            "source_description": ep["source_description"] or "",
            "processed": False,
        }
        for ep in episodes
    ]


# ── graph.set-ontology compat ────────────────────────────────────────────────

@router.post("/graph/set-ontology")
async def graph_set_ontology(body: EntityTypesRequest | None = None):
    if body is not None:
        store_ontology(
            graph_ids=body.graph_ids,
            user_ids=body.user_ids,
            entity_types=body.entity_types,
            edge_types=body.edge_types,
        )
    return {"success": True}


# ── graph.create ──────────────────────────────────────────────────────────────

@router.post("/graph/create", response_model=GraphResponse)
async def graph_create(body: GraphCreateRequest, request: Request):
    # graphiti has no explicit "create graph" — groups are implicit
    graph_id = body.graph_id or body.name or f"graph_{datetime.now(timezone.utc).timestamp()}"
    return GraphResponse(
        graph_id=graph_id,
        name=body.name or graph_id,
        created_at=datetime.now(timezone.utc),
    )


# ── graph.search ──────────────────────────────────────────────────────────────

@router.post("/graph/search", response_model=GraphSearchResponse)
async def graph_search(body: GraphSearchRequest, request: Request):
    """Search related graph objects under one shared read slot."""
    graphiti = get_graphiti(request)
    group_id = body.graph_id or body.user_id or body.session_id
    limit = clamp_list_limit(body.limit)
    scope = body.scope or "edges"
    if scope not in {"edges", "nodes", "episodes"}:
        raise HTTPException(status_code=HTTP_UNPROCESSABLE, detail="Unsupported search scope")

    async with _read_budget():
        candidates = await graphiti.search(
            query=body.query,
            group_ids=[group_id] if group_id else None,
            num_results=limit,
        )
        edges = [edge for edge in candidates if _matches_min_score(edge, body.min_score)]
        if scope == "nodes":
            return GraphSearchResponse(nodes=await _search_nodes(graphiti.driver, edges, limit))
        if scope == "episodes":
            episode_ids = list(dict.fromkeys(uid for edge in edges for uid in edge.episodes))
            episodes = await _search_episodes(graphiti.driver, episode_ids[:limit])
            return GraphSearchResponse(
                episodes=[_episode_response(episode) for episode in episodes.values()]
            )
        return await _search_edges(graphiti.driver, edges, limit)


def _matches_min_score(edge: EntityEdge, minimum: float) -> bool:
    """Preserve the legacy default for Graphiti edges without a score."""
    score = getattr(edge, "score", None)
    return (1.0 if score is None else score) >= minimum


async def _search_episodes(driver, episode_ids: list[str]) -> dict[str, EpisodicNode]:
    """Load distinct episode references while the caller holds the read slot."""
    episodes = {}
    for episode_id in dict.fromkeys(episode_ids):
        try:
            episodes[episode_id] = await EpisodicNode.get_by_uuid(driver, episode_id)
        except NodeNotFoundError:
            continue
    return episodes


async def _search_edges(driver, candidates: list[EntityEdge], limit: int) -> GraphSearchResponse:
    """Build compatible edge and fact results with first-episode provenance."""
    edges = [edge for edge in candidates if edge.created_at is not None][:limit]
    episodes = await _search_episodes(driver, [edge.episodes[0] for edge in edges if edge.episodes])
    mapped = [
        _edge_response(edge, _source_description(episodes, edge.episodes[0] if edge.episodes else None))
        for edge in edges
    ]
    return GraphSearchResponse(
        edges=mapped,
        facts=[edge.fact for edge in mapped],
        results=[
            GraphSearchResult(uuid=edge.uuid, fact=edge.fact, score=getattr(edge, "score", None))
            for edge in edges
        ],
    )


async def _search_nodes(driver, edges: list[EntityEdge], limit: int) -> list[NodeResponse]:
    """Hydrate only the ranked edge endpoints selected for the node response."""
    provenance: dict[str, str | None] = {}
    for edge in edges:
        for node_id in (edge.source_node_uuid, edge.target_node_uuid):
            if provenance.get(node_id) is None:
                provenance[node_id] = edge.episodes[0] if edge.episodes else None

    nodes = []
    for node_id in list(provenance)[:limit]:
        try:
            nodes.append(await EntityNode.get_by_uuid(driver, node_id))
        except NodeNotFoundError:
            continue
    episodes = await _search_episodes(
        driver, [episode_id for node in nodes if (episode_id := provenance[node.uuid])]
    )
    return [_node_response(node, _source_description(episodes, provenance[node.uuid])) for node in nodes]


def _source_description(episodes: dict[str, EpisodicNode], episode_id: str | None) -> str | None:
    """Return the source description for an available episode reference."""
    episode = episodes.get(episode_id) if episode_id is not None else None
    return episode.source_description if episode is not None else None


@router.post("/graph/add-fact-triple", response_model=AddTripleResponse)
async def add_fact_triple(body: AddFactTripleRequest, request: Request):
    """Write a fact triple under the graph mutation lock."""
    async with mutation_slot():
        edge, source, target = await add_fact_triplet(get_graphiti(request), body)
    return AddTripleResponse(
        edge=_edge_response(edge),
        source_node=_node_response(source),
        target_node=_node_response(target),
    )


# ── graph.node.get_by_graph_id (POST) ─────────────────────────────────────────

@router.post("/graph/node/graph/{graph_id}", response_model=list[NodeResponse])
async def get_nodes_by_graph_id(
    graph_id: str,
    body: NodeListByGraphRequest,
    request: Request,
):
    graphiti = get_graphiti(request)
    try:
        async with _read_budget():
            nodes = await EntityNode.get_by_group_ids(
                graphiti.driver,
                group_ids=[graph_id],
                limit=clamp_list_limit(body.limit),
                uuid_cursor=body.uuid_cursor,
            )
    except GroupsNodesNotFoundError:
        return []
    return [_node_response(node) for node in nodes]


def _ensure_custom_label(labels: list[str]) -> list[str]:
    """Ensure nodes have at least one non-default label so mirofish entity filter passes."""
    custom = [l for l in labels if l not in ("Entity", "Node")]
    if not custom:
        labels.append("ExtractedEntity")
    return labels


# ── graph.node.get ────────────────────────────────────────────────────────────

@router.get("/graph/node/{uuid}", response_model=NodeResponse)
async def get_node_by_uuid(uuid: str, request: Request):
    graphiti = get_graphiti(request)
    async with _read_budget():
        node = await EntityNode.get_by_uuid(graphiti.driver, uuid=uuid)
    return _node_response(node)


@router.delete("/graph/node/{uuid}")
async def delete_graph_node(uuid: str, request: Request):
    """Delete an entity and its incident relationships under the mutation lock."""
    driver = get_graphiti(request).driver
    async with mutation_slot():
        node = await _get_node_for_mutation(driver, uuid)
        await node.delete(driver)
    return {"message": "Node deleted"}


@router.patch("/graph/node/{uuid}", response_model=NodeResponse)
async def patch_graph_node(uuid: str, request: Request, body: NodePatchRequest | None = None):
    """Apply supplied node fields while preserving the remaining graph data."""
    graphiti = get_graphiti(request)
    updates = body.model_dump(exclude_unset=True, exclude_none=True) if body else {}
    if not updates:
        async with _read_budget():
            node = await _get_node_for_mutation(graphiti.driver, uuid)
        return _node_response(node)

    async with mutation_slot():
        node = await _get_node_for_mutation(graphiti.driver, uuid)
        await _save_patched_node(graphiti, node, updates)
    return _node_response(node)


async def _get_node_for_mutation(driver, node_id: str) -> EntityNode:
    """Translate a missing entity into the HTTP response for maintenance routes."""
    try:
        return await EntityNode.get_by_uuid(driver, node_id)
    except NodeNotFoundError as exc:
        raise HTTPException(status_code=HTTP_NOT_FOUND, detail="Node not found") from exc


async def _save_patched_node(graphiti, node: EntityNode, updates: dict) -> None:
    """Preserve the name embedding and remove custom labels replaced by the patch."""
    driver = graphiti.driver
    removed_labels = []
    if "labels" in updates:
        # Graphiti's save adds labels without clearing the previous labels.
        labels = updates["labels"]
        removed_labels = sorted(set(node.labels) - set(labels) - {"Entity"})
        try:
            validate_node_labels(labels + removed_labels)
        except NodeLabelValidationError as exc:
            raise HTTPException(status_code=HTTP_UNPROCESSABLE, detail=str(exc)) from exc

    name_changed = "name" in updates and updates["name"] != node.name
    for field, value in updates.items():
        setattr(node, field, value)
    if name_changed:
        await node.generate_name_embedding(graphiti.embedder)
    elif node.name_embedding is None:
        await node.load_name_embedding(driver)
    await node.save(driver)
    if removed_labels:
        label_expression = ":".join(removed_labels)
        query = f"MATCH (n:Entity {{uuid: $uuid}}) REMOVE n:{label_expression}"
        if driver.provider == GraphProvider.NEO4J:
            await driver.execute_query(query, params={"uuid": node.uuid})
        else:
            await driver.execute_query(query, uuid=node.uuid)


def _node_response(node: EntityNode, source_description: str | None = None) -> NodeResponse:
    """Map a Graphiti entity without modifying its stored labels."""
    return NodeResponse(
        uuid=node.uuid,
        name=node.name,
        group_id=node.group_id,
        summary=node.summary or "",
        labels=_ensure_custom_label(list(getattr(node, "labels", []))),
        attributes=node.attributes or {},
        created_at=getattr(node, "created_at", None),
        source_description=source_description,
    )


# ── graph.node.get_entity_edges ───────────────────────────────────────────────

@router.get("/graph/node/{uuid}/entity-edges", response_model=list[EdgeResponse])
async def get_node_entity_edges(uuid: str, request: Request):
    graphiti = get_graphiti(request)
    async with _read_budget():
        edges = await EntityEdge.get_by_node_uuid(graphiti.driver, node_uuid=uuid)
    return [_edge_response(edge) for edge in edges]


# ── graph.edge.get_by_graph_id (POST) ─────────────────────────────────────────

@router.post("/graph/edge/graph/{graph_id}", response_model=list[EdgeResponse])
async def get_edges_by_graph_id(
    graph_id: str,
    body: EdgeListByGraphRequest,
    request: Request,
):
    graphiti = get_graphiti(request)
    try:
        async with _read_budget():
            edges = await EntityEdge.get_by_group_ids(
                graphiti.driver,
                group_ids=[graph_id],
                limit=clamp_list_limit(body.limit),
                uuid_cursor=body.uuid_cursor,
            )
    except GroupsEdgesNotFoundError:
        return []
    return [_edge_response(edge) for edge in edges]


def _edge_response(edge: EntityEdge, source_description: str | None = None) -> EdgeResponse:
    """Map the edge fields exposed by the SDK."""
    return EdgeResponse(
        uuid=edge.uuid,
        name=edge.name,
        group_id=edge.group_id,
        fact=edge.fact or "",
        source_node_uuid=edge.source_node_uuid,
        target_node_uuid=edge.target_node_uuid,
        created_at=getattr(edge, "created_at", None),
        expired_at=getattr(edge, "expired_at", None),
        valid_at=getattr(edge, "valid_at", None),
        invalid_at=getattr(edge, "invalid_at", None),
        episodes=list(getattr(edge, "episodes", []) or []),
        attributes=getattr(edge, "attributes", {}) or {},
        source_description=source_description,
    )


@router.delete("/graph/edge/{uuid}")
async def delete_graph_edge(uuid: str, request: Request):
    """Delete an entity edge under the mutation lock."""
    driver = get_graphiti(request).driver
    async with mutation_slot():
        try:
            edge = await EntityEdge.get_by_uuid(driver, uuid)
        except EdgeNotFoundError as exc:
            raise HTTPException(status_code=HTTP_NOT_FOUND, detail="Edge not found") from exc
        await edge.delete(driver)
    return {"message": "Edge deleted"}


# ── graph.episode.get ─────────────────────────────────────────────────────────

def _queued_episode_response(
    uuid: str, queued: EpisodeJobStatus, now: datetime
) -> EpisodeResponse:
    """Build the polling response for an episode owned by an ingest job."""
    episode = queued.episode or {}
    error = queued.error if queued.status == STATUS_FAILED else None
    if queued.status == STATUS_CANCELLED:
        error = "Episode was cancelled"
    return EpisodeResponse(
        uuid=uuid,
        name=episode.get("name") or "",
        content=episode.get("content") or "",
        source_description=episode.get("source_description") or "",
        source=str(episode.get("source") or "message"),
        created_at=parse_datetime(episode.get("reference_time")) or now,
        group_id=queued.graph_id or "",
        processed=queued.status == STATUS_DONE,
        error=error,
        real_uuid=queued.result_uuid,
    )


async def _stored_episode_response(uuid: str, graphiti, now: datetime) -> EpisodeResponse:
    """Build the response for an episode that already exists in Neo4j."""
    try:
        async with _read_budget():
            ep = await EpisodicNode.get_by_uuid(graphiti.driver, uuid=uuid)
    except Exception:
        raise HTTPException(status_code=HTTP_NOT_FOUND, detail="Episode not found")
    return _episode_response(ep, created_at_default=now)


def _episode_response(ep: EpisodicNode, *, created_at_default: datetime | None = None) -> EpisodeResponse:
    """Map a stored episode without making another graph query."""
    source = getattr(ep, "source", "message")
    return EpisodeResponse(
        uuid=ep.uuid,
        name=ep.name,
        content=ep.content,
        source_description=getattr(ep, "source_description", ""),
        source=str(getattr(source, "value", source)),
        created_at=getattr(ep, "created_at", None) or created_at_default,
        group_id=getattr(ep, "group_id", ""),
        processed=True,
        real_uuid=ep.uuid,
    )


@router.get("/graph/episodes/{uuid}", response_model=EpisodeResponse)
async def get_episode_by_uuid(uuid: str, request: Request):
    """Return an episode by uuid, including queued writes that are not in Neo4j yet.

    Resolve the durable ingest job first, then query Neo4j for a real UUID.
    """
    graphiti = get_graphiti(request)
    now = datetime.now(timezone.utc)

    queued = await lookup_episode_job(uuid)
    if queued is not None:
        if (
            queued.status == STATUS_DONE
            and queued.episode is None
            and queued.result_uuid
        ):
            refreshed = await _alias_episode_response(
                uuid, queued, graphiti, now=now
            )
            if refreshed is not None:
                return refreshed
        return _queued_episode_response(uuid, queued, now)

    return await _stored_episode_response(uuid, graphiti, now)


async def _alias_episode_response(
    uuid: str, queued: EpisodeJobStatus, graphiti, *, now: datetime
) -> EpisodeResponse | None:
    """Load the real episode when the job row (and its payload) was pruned."""
    try:
        async with _read_budget():
            ep = await EpisodicNode.get_by_uuid(graphiti.driver, queued.result_uuid)
    except Exception:
        return None
    response = _episode_response(ep, created_at_default=now)
    response.uuid = uuid
    return response


@router.delete("/graph/episodes/{uuid}")
async def delete_episode_by_uuid_route(uuid: str, request: Request):
    """Delete an episode, or cancel its queued write if it has not landed yet.

    Cancellation is per episode: a pending job's other episodes keep running. A
    ``running`` episode cannot be cancelled safely (its worker may already be
    inside ``add_episode``), so the API answers 409 instead of acknowledging a
    delete that would not actually stop the write. An episode that already
    landed is deleted from Neo4j under the cross-process mutation lock.
    """
    graphiti = get_graphiti(request)

    queued = await lookup_episode_job(uuid)
    if queued is not None:
        return await _delete_queued_episode(uuid, queued, graphiti)

    return await _delete_landed_episode(uuid, graphiti)


async def _delete_queued_episode(
    uuid: str, queued: EpisodeJobStatus, graphiti
) -> dict[str, str]:
    """Handle a delete for an episode whose write is tracked by the queue."""
    if queued.status == STATUS_RUNNING:
        raise HTTPException(
            status_code=HTTP_CONFLICT,
            detail=(
                "Episode is currently being written and cannot be cancelled; "
                "retry the delete after its ingest job finishes"
            ),
        )
    if queued.status == STATUS_DONE:
        return await _delete_written_episode(uuid, queued, graphiti)
    if queued.status == STATUS_PENDING:
        return await _cancel_pending_episode(uuid)
    # Failed without a written episode, or already cancelled: terminal no-op.
    return {"message": "Episode deleted", "uuid": uuid, "status": queued.status}


async def _delete_written_episode(
    uuid: str, queued: EpisodeJobStatus, graphiti
) -> dict[str, str]:
    """Delete an already written episode by its recorded real uuid."""
    if not queued.result_uuid:
        # Bulk mapping failure: acknowledging a delete we cannot perform would
        # be a fake success.
        raise HTTPException(
            status_code=HTTP_CONFLICT,
            detail=(
                "Episode was written but its real uuid was not recorded; "
                "cannot locate it for deletion"
            ),
        )
    async with mutation_slot():
        deleted = await delete_episode_by_uuid(graphiti, queued.result_uuid)
        if not deleted:
            raise HTTPException(status_code=HTTP_NOT_FOUND, detail="Episode not found")
        # Do not keep answering processed:true for an episode that no longer exists.
        await forget_episode_job(uuid)
        if queued.kind == "batch_item" and queued.batch_id and queued.item_id:
            from engine import zep_batches

            await zep_batches.mark_item_deleted(queued.batch_id, queued.item_id)
    return {"message": "Episode deleted", "uuid": uuid, "status": queued.status}


async def _cancel_pending_episode(uuid: str) -> dict[str, str]:
    """Cancel one pending episode without touching its siblings."""
    result = await cancel_episode_job(uuid)
    if result is None:
        raise HTTPException(status_code=HTTP_NOT_FOUND, detail="Episode not found")
    if not result["cancelled"]:
        raise HTTPException(
            status_code=HTTP_CONFLICT,
            detail=(
                "Episode started being written before cancellation; "
                "retry the delete after its ingest job finishes"
            ),
        )
    return {
        "message": "Episode cancelled",
        "uuid": uuid,
        "status": STATUS_CANCELLED,
        "job_status": result["status"],
    }


async def _delete_landed_episode(uuid: str, graphiti) -> dict[str, str]:
    """Delete an episode that already exists in Neo4j."""
    async with mutation_slot():
        deleted = await delete_episode_by_uuid(graphiti, uuid)
    if not deleted:
        raise HTTPException(status_code=HTTP_NOT_FOUND, detail="Episode not found")
    return {"message": "Episode deleted", "uuid": uuid}


# ── graph statistics ──────────────────────────────────────────────────────────

@router.get("/graph/{graph_id}/statistics", response_model=GraphStatisticsResponse)
async def get_graph_statistics(graph_id: str, request: Request):
    """Return graph counts without transferring all graph records."""
    graphiti = get_graphiti(request)
    driver = graphiti.driver

    return GraphStatisticsResponse(
        graph_id=graph_id,
        node_count=await _count_graph_records(
            driver, "MATCH (n:Entity {group_id: $graph_id}) RETURN count(n) AS c", graph_id
        ),
        edge_count=await _count_graph_records(
            driver, "MATCH ()-[e:RELATES_TO {group_id: $graph_id}]->() RETURN count(e) AS c", graph_id
        ),
        episode_count=await _count_graph_records(
            driver, "MATCH (e:Episodic {group_id: $graph_id}) RETURN count(e) AS c", graph_id
        ),
    )


async def _count_graph_records(driver, query: str, graph_id: str) -> int:
    """Bind the graph ID using the configured driver's parameter convention."""
    if driver.provider == GraphProvider.NEO4J:
        records = await _query_graph_records(driver, query, params={"graph_id": graph_id})
    elif driver.provider == GraphProvider.FALKORDB:
        records = await _query_graph_records(driver, query, graph_id=graph_id)
    else:
        raise ValueError(f"Unsupported graph driver: {driver.provider}")
    return _as_int(_record_get(records[0], "c"))


# ── graph.delete ──────────────────────────────────────────────────────────────

@router.delete("/graph/{graph_id}")
async def delete_graph(graph_id: str, request: Request):
    graphiti = get_graphiti(request)
    driver = graphiti.driver

    # Serialised with ingest: a delete on a big graph is expensive. Pending jobs
    # of this graph are cancelled under the lock; otherwise they would keep
    # writing after the delete and resurrect the graph.
    async with mutation_slot(cancel_graph=graph_id, forget_episodes=True):
        episodes = await EpisodicNode.get_by_group_ids(driver, group_ids=[graph_id])
        for ep in episodes:
            await graphiti.remove_episode(ep.uuid)

    return {"deleted": True, "graph_id": graph_id, "episodes_removed": len(episodes)}


# ── graph.list-all (issue #12) ────────────────────────────────────────────────
#
# All graphs share ONE Neo4j database; graphiti partitions them by the
# `group_id` property on nodes/edges (driver.clone(database=...) is a no-op in
# graphiti-core 0.29.x). So "list all graphs" is a GROUP BY group_id scan over
# the configured database — not SHOW DATABASES, which would both miss real
# graphs and leak unrelated Neo4j databases on shared instances.

def _record_get(record, key):
    """Read a field from a result record regardless of whether it is a dict,
    a Neo4j Record (subscript), or a plain namespace (attribute)."""
    try:
        value = record[key]
        if value is not None:
            return value
    except (KeyError, IndexError, TypeError):
        pass
    return getattr(record, key, None)


async def _query_graph_records(driver, query: str, **kwargs):
    """Return records from Neo4j's named result or FalkorDB's result tuple."""
    async with _read_budget():
        result = await driver.execute_query(query, **kwargs)
    return result[0] if isinstance(result, tuple) else result.records


async def _aggregate_nodes_by_graph(driver) -> dict[str, dict]:
    """Count Entity nodes and earliest creation time per ``group_id``.

    A failure degrades to an empty map instead of aborting the listing.
    """
    nodes_by_gid: dict[str, dict] = {}
    try:
        records = await _query_graph_records(
            driver,
            "MATCH (n:Entity) WHERE n.group_id IS NOT NULL "
            "RETURN n.group_id AS gid, count(n) AS c, min(n.created_at) AS t"
        )
    except Exception:
        logger.warning("list-all: node aggregation failed", exc_info=True)
        return nodes_by_gid
    for record in records:
        gid = _record_get(record, "gid")
        if not gid:
            continue
        nodes_by_gid[str(gid)] = {
            "node_count": _as_int(_record_get(record, "c")),
            "created_at": _as_datetime(_record_get(record, "t")),
        }
    return nodes_by_gid


async def _aggregate_edges_by_graph(driver) -> dict[str, int]:
    """Count ``RELATES_TO`` edges per ``group_id``, degrading to an empty map."""
    edge_counts: dict[str, int] = {}
    try:
        records = await _query_graph_records(
            driver,
            "MATCH ()-[e:RELATES_TO]->() WHERE e.group_id IS NOT NULL "
            "RETURN e.group_id AS gid, count(e) AS c"
        )
    except Exception:
        logger.warning("list-all: edge aggregation failed", exc_info=True)
        return edge_counts
    for record in records:
        gid = _record_get(record, "gid")
        if gid:
            edge_counts[str(gid)] = _as_int(_record_get(record, "c"))
    return edge_counts


async def _list_all_graphs(driver, *, limit: int, offset: int) -> GraphListResponse:
    """Aggregate every graph (group_id) in one pass per side — two queries
    total, no N+1. A failure on either side degrades to zeros, never aborts."""
    nodes_by_gid = await _aggregate_nodes_by_graph(driver)
    edge_counts = await _aggregate_edges_by_graph(driver)

    # A graph may exist with edges but no Entity nodes yet (or vice versa);
    # union every group_id seen on either side.
    items = [
        GraphListItem(
            graph_id=gid,
            name=gid,
            node_count=nodes_by_gid.get(gid, {}).get("node_count", 0),
            edge_count=edge_counts.get(gid, 0),
            created_at=nodes_by_gid.get(gid, {}).get("created_at"),
        )
        for gid in set(nodes_by_gid) | set(edge_counts)
    ]

    total_count = len(items)
    # Global sort FIRST, then paginate, so offset/limit are meaningful.
    items.sort(
        key=lambda it: (
            it.created_at is None,
            -(it.created_at.timestamp() if it.created_at else 0),
            it.name,
        )
    )
    page = items[offset : offset + limit] if offset >= 0 else items[:limit]

    return GraphListResponse(
        graphs=page,
        total_count=total_count,
        limit=limit,
        offset=offset,
    )


def _as_int(value) -> int:
    return value if isinstance(value, int) else 0


def _as_datetime(value):
    return value if isinstance(value, datetime) else None


@router.get("/graph/list-all", response_model=GraphListResponse)
async def list_all_graphs(request: Request, limit: int = 50, offset: int = 0):
    graphiti = get_graphiti(request)
    return await _list_all_graphs(
        graphiti.driver, limit=clamp_list_limit(limit), offset=clamp_cursor(offset)
    )


# ── entity types ──────────────────────────────────────────────────────────────

@router.put("/entity-types")
async def set_entity_types(body: EntityTypesRequest):
    compiled = store_ontology(
        graph_ids=body.graph_ids,
        user_ids=body.user_ids,
        entity_types=body.entity_types,
        edge_types=body.edge_types,
    )
    return {
        "message": "ok",
        "graph_ids": body.graph_ids,
        "user_ids": body.user_ids,
        "entity_type_count": len(compiled.entity_types),
        "edge_type_count": len(compiled.edge_types),
    }
