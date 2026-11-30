from contextlib import AsyncExitStack, asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from config import settings
from database import init_db
from engine.bulk_ingest import is_retryable_ingest_error
from engine.graphiti_engine import create_graphiti
from engine.ingest_queue import (
    MutationTimeoutError,
    enqueue_job,
    queue_stats,
    start_queue,
    stop_queue,
)
from engine.ingest_tasks import KIND_BATCH_ITEM
from engine.zep_batches import (
    close_store,
    init_store as init_batch_store,
    resume_orphaned_items,
)
from routers.http_status import HTTP_CONFLICT
from routers import sessions
from routers import memory
from routers import messages
from routers import users
from routers import graph
from routers import batches
from routers import facts


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Start Graphiti, both SQLite stores and the ingest queue, then stop them.

    Startup order matters: the batch store and the queue share the SQLite file,
    and workers may claim ``batch_item`` jobs immediately, so both stores must be
    ready before the queue starts. Shutdown drains in-flight writes and parks the
    remainder back to ``pending`` for the next process.
    """
    async with AsyncExitStack() as resources:
        # Startup
        app.state.graphiti = create_graphiti(settings)
        resources.push_async_callback(app.state.graphiti.driver.close)
        await app.state.graphiti.build_indices_and_constraints()
        await init_db()
        # Batch/item status is durable so a batch_item job claimed by another process
        # (or after a restart) sees the same state instead of leaving the batch stuck.
        await init_batch_store(settings.sqlite_path)
        resources.push_async_callback(close_store)
        # Every graph write goes through this bounded, persistent queue so a burst of
        # clients cannot fan out unbounded writes onto Neo4j (CPU saturation).
        await start_queue(
            db_path=settings.sqlite_path,
            graphiti=app.state.graphiti,
            concurrency=settings.graph_max_concurrent_ingest,
            poll_interval=settings.graph_ingest_poll_interval_seconds,
            max_pending=settings.graph_ingest_max_pending,
            max_attempts=settings.graph_ingest_max_attempts,
            retry_backoff_seconds=settings.graph_ingest_retry_backoff_seconds,
            retryable=is_retryable_ingest_error,
            job_timeout_seconds=settings.graph_ingest_job_timeout_seconds,
            drain_timeout_seconds=settings.graph_ingest_drain_timeout_seconds,
        )
        # Shutdown: let in-flight writes finish, park the rest back to pending.
        resources.push_async_callback(
            stop_queue, grace_seconds=settings.graph_shutdown_grace_seconds
        )
        # A crash between "/process marks an item processing" and "its job is
        # inserted" leaves an item with no live job. Re-enqueue those now so the
        # batch can still converge; items whose episode already finished or was
        # cancelled are finalised by the same call.
        await resume_orphaned_items(enqueue_job, kind=KIND_BATCH_ITEM)
        yield


app = FastAPI(
    title="OpenZep",
    description="Self-hosted Zep API-compatible memory service powered by Graphiti",
    version="0.1.0",
    lifespan=lifespan,
)

app.include_router(sessions.router)
app.include_router(memory.router)
app.include_router(messages.router)
app.include_router(users.router)
app.include_router(users._compat_router)
app.include_router(graph.router)
app.include_router(batches.router)
app.include_router(facts.router)


@app.exception_handler(MutationTimeoutError)
async def mutation_timeout_handler(request: Request, exc: MutationTimeoutError):
    """Answer 409 when a destructive operation could not drain ingest in time."""
    return JSONResponse(status_code=HTTP_CONFLICT, content={"detail": str(exc)})


@app.get("/healthz")
async def healthz():
    """Return service liveness plus current ingestion-queue depth."""
    return {"status": "ok", "ingest_queue": await queue_stats()}
