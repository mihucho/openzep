from pydantic import PositiveInt
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    # LLM — must be set in .env, no defaults
    llm_api_key: str
    llm_base_url: str
    llm_model: str
    llm_small_model: str | None = None

    # Embedder — defaults to same endpoint as LLM
    embedder_api_key: str | None = None
    embedder_base_url: str | None = None
    embedder_model: str = "text-embedding-3-small"

    # Graph DB backend: "neo4j" or "falkordb"
    graph_db: str = "neo4j"

    # Neo4j
    neo4j_uri: str = "bolt://localhost:7687"
    neo4j_user: str = "neo4j"
    neo4j_password: str = "password123"
    # Pooled connections can be dropped silently by a NAT/firewall while idle.
    # The driver's defaults (liveness check off, 1h lifetime) hand such half-open
    # connections back out, and the first read fails. Check a connection that has
    # been idle this long before reusing it, and retire connections older than
    # the lifetime. Keep the lifetime below the network's idle timeout.
    neo4j_liveness_check_timeout_seconds: float = 30.0
    neo4j_max_connection_lifetime_seconds: float = 300.0
    neo4j_connection_timeout_seconds: float = 10.0

    # FalkorDB
    falkordb_host: str = "localhost"
    falkordb_port: int = 6379

    # SQLite
    sqlite_path: str = "openzep.db"

    # Auth
    api_key: str | None = None  # if set, require Authorization: Bearer <key>

    # Episode ingestion tuning (issue #4). Slow upstream LLMs need longer windows.
    graph_max_bulk_retries: int = 2
    graph_max_single_retries: int = 2
    graph_bulk_timeout_seconds: int = 90
    graph_single_timeout_seconds: int = 60

    # Ingestion queue: every graph write goes through one bounded worker pool so a
    # burst of clients cannot fan out unbounded writes onto Neo4j (CPU saturation).
    graph_max_concurrent_ingest: int = 2
    graph_max_concurrent_reads: PositiveInt = 4
    # Bound graphiti's internal fan-out and the amount of work per bulk call.
    graph_max_coroutines: PositiveInt = 4
    graph_bulk_chunk_size: PositiveInt = 50
    # Hard cap on messages queued by one session-memory request.
    graph_max_session_messages: PositiveInt = 200
    # Maximum messages per session-memory job.
    graph_session_memory_chunk_size: PositiveInt = 20
    graph_ingest_max_pending: int = 5000
    graph_ingest_poll_interval_seconds: float = 0.2
    graph_ingest_max_attempts: int = 3
    graph_ingest_retry_backoff_seconds: float = 5.0
    # Hard cap on episodes per request / items per batch. The queue's backlog is
    # measured in work units, and this cap also bounds each request's size.
    graph_max_batch_size: int = 500
    # One handler (single / session-memory / batch-item job) may not run forever:
    # a hung upstream is cancelled and recorded as a retryable timeout.
    graph_ingest_job_timeout_seconds: float = 300.0
    # Destructive operations wait at most this long for ingest to drain, then
    # answer 409 instead of blocking the caller.
    graph_ingest_drain_timeout_seconds: float = 60.0
    graph_shutdown_grace_seconds: int = 15

    model_config = {"env_file": ".env", "env_file_encoding": "utf-8"}


settings = Settings()
