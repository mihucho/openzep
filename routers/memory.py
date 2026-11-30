import uuid

from fastapi import APIRouter, Depends, HTTPException, Request, status

from config import settings
from database import get_db
from deps import get_graphiti, verify_api_key
from engine.context_assembly import ContextBlockConfig, assemble_context_block
from engine.data_ingestion import MAX_DATA_SIZE
from engine.graphiti_engine import clear_session_graph
from engine.ingest_payloads import SessionMemoryPayload
from engine.ingest_queue import EnqueueSpec, mutation_slot
from engine.ingest_tasks import KIND_SESSION_MEMORY
from engine.read_budget import read_budget
from models.memory import AddMemoryRequest, AddMemoryResponse, Fact, MemoryResponse
from routers.http_status import HTTP_UNPROCESSABLE
from routers.queue_http import enqueue_many_or_429

router = APIRouter(prefix="/api/v2/sessions", tags=["memory"])


@router.post(
    "/{session_id}/memory",
    response_model=AddMemoryResponse,
    status_code=status.HTTP_200_OK,
    dependencies=[Depends(verify_api_key)],
)
async def add_memory(
    session_id: str,
    *,
    body: AddMemoryRequest,
    request: Request,
    db=Depends(get_db),
):
    """Queue all message chunks of one request atomically.

    The HTTP call returns once the jobs are durable; graph writes happen later in
    the bounded ingestion queue and retries survive process restarts.
    """
    # Verify session exists
    row = await (await db.execute("SELECT * FROM sessions WHERE session_id = ?", (session_id,))).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Session not found")

    if len(body.messages) > settings.graph_max_session_messages:
        raise HTTPException(
            status_code=HTTP_UNPROCESSABLE,
            detail=(
                f"Request exceeds maximum of {settings.graph_max_session_messages} messages. "
                "Please split large requests before ingestion."
            ),
        )

    messages = [m.model_dump() for m in body.messages]
    if not messages:
        return AddMemoryResponse(ok=True)
    for index, message in enumerate(messages):
        if len(message.get("content") or "") > MAX_DATA_SIZE:
            raise HTTPException(
                status_code=HTTP_UNPROCESSABLE,
                detail=(
                    f"Message {index} exceeds maximum size of {MAX_DATA_SIZE} characters. "
                    "Please chunk large messages before ingestion."
                ),
            )

    # One stable id per message so a retried job skips messages it already wrote
    # instead of duplicating them in the graph.
    message_uuids = [str(uuid.uuid4()) for _ in messages]
    # Durable + bounded: the write lands in the SQLite ingest queue instead of an
    # unbounded BackgroundTasks fan-out (which used to saturate Neo4j CPU).
    await enqueue_many_or_429(_session_memory_jobs(session_id, messages, message_uuids))
    return AddMemoryResponse(ok=True)


def _session_memory_jobs(
    session_id: str, messages: list[dict], message_uuids: list[str]
) -> list[EnqueueSpec]:
    """Build ordered job specs by slicing messages and their UUIDs together."""
    chunk_size = settings.graph_session_memory_chunk_size
    jobs = []
    for start in range(0, len(messages), chunk_size):
        end = start + chunk_size
        chunk_uuids = message_uuids[start:end]
        jobs.append(EnqueueSpec(
            kind=KIND_SESSION_MEMORY,
            graph_id=session_id,
            payload=SessionMemoryPayload(
                session_id=session_id,
                messages=messages[start:end],
                episode_uuids=chunk_uuids,
            ),
            episode_uuids=chunk_uuids,
        ))
    return jobs


@router.get(
    "/{session_id}/memory",
    response_model=MemoryResponse,
    dependencies=[Depends(verify_api_key)],
)
async def get_memory(
    session_id: str,
    request: Request,
    lastn: int = 10,
    max_tokens: int = 4000,
    include_summary: bool = True,
    min_rating: float = 0.0,
    query: str = "",
    db=Depends(get_db),
):
    row = await (await db.execute("SELECT * FROM sessions WHERE session_id = ?", (session_id,))).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Session not found")

    graphiti = get_graphiti(request)
    user_id = row["user_id"] if "user_id" in row.keys() and row["user_id"] else session_id
    async with read_budget():
        context_block = await assemble_context_block(
            graphiti=graphiti,
            user_id=user_id,
            group_ids=[session_id],
            query=query,
            config=ContextBlockConfig(
                max_tokens=max_tokens,
                max_facts=lastn,
                include_summary=include_summary,
                include_dates=True,
                filter_invalid=True,
                min_score=min_rating,
            ),
        )

    facts = [
        Fact(
            uuid=fact.uuid,
            fact=fact.fact,
            created_at=fact.created_at.isoformat() if fact.created_at else None,
            valid_at=fact.valid_at.isoformat() if fact.valid_at else None,
            invalid_at=fact.invalid_at.isoformat() if fact.invalid_at else None,
            expired_at=fact.expired_at.isoformat() if fact.expired_at else None,
            score=fact.score,
        )
        for fact in context_block.facts
    ]
    return MemoryResponse(
        context=context_block.context,
        user_summary=context_block.user_summary,
        facts=facts,
        messages=[],
    )


@router.delete(
    "/{session_id}/memory",
    status_code=status.HTTP_200_OK,
    dependencies=[Depends(verify_api_key)],
)
async def delete_memory(
    session_id: str,
    request: Request,
    db=Depends(get_db),
):
    row = await (await db.execute("SELECT * FROM sessions WHERE session_id = ?", (session_id,))).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Session not found")

    graphiti = get_graphiti(request)
    # Serialised destructive work: never run alongside parallel ingest writes.
    # Pending jobs for this session are cancelled, so they cannot repopulate the
    # graph after the delete.
    async with mutation_slot(cancel_graph=session_id):
        await clear_session_graph(graphiti, session_id)
    return {"message": "Memory deleted"}
