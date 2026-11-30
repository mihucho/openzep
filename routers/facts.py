from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel

from deps import get_graphiti, verify_api_key
from engine.graphiti_engine import delete_fact_by_uuid, get_fact_by_uuid
from engine.ingest_queue import mutation_slot
from engine.read_budget import read_budget
from routers.http_status import HTTP_NOT_FOUND

router = APIRouter(prefix="/api/v2/facts", tags=["facts"])


class FactResponse(BaseModel):
    uuid: str
    fact: str
    created_at: str | None = None
    group_id: str | None = None


@router.get(
    "/{fact_uuid}",
    response_model=FactResponse,
    dependencies=[Depends(verify_api_key)],
)
async def get_fact(fact_uuid: str, request: Request):
    graphiti = get_graphiti(request)
    async with read_budget():
        fact = await get_fact_by_uuid(graphiti, fact_uuid)
    if not fact:
        raise HTTPException(status_code=HTTP_NOT_FOUND, detail="Fact not found")
    return FactResponse(**fact)


@router.delete(
    "/{fact_uuid}",
    dependencies=[Depends(verify_api_key)],
)
async def delete_fact(fact_uuid: str, request: Request):
    """Delete one fact under the cross-process mutation lock.

    Deleting an entity edge mutates the graph, so it must not overlap an
    in-flight ingest write in this or any other API process. Pending ingest jobs
    for the graph are deliberately **not** cancelled: they may legitimately
    recreate an equivalent edge after this call, and cancelling them would drop
    unrelated queued writes.
    """
    graphiti = get_graphiti(request)
    async with mutation_slot():
        deleted = await delete_fact_by_uuid(graphiti, fact_uuid)
    if not deleted:
        raise HTTPException(status_code=HTTP_NOT_FOUND, detail="Fact not found")
    return {"message": "Fact deleted"}
