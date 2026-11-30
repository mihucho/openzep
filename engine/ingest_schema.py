"""SQLite schema and query constants for the ingestion queue.

Kept separate so :mod:`engine.ingest_queue` stays focused on claim/execute
logic and below the repository's file-size limit.
"""

import aiosqlite

from engine.sqlite_utils import add_missing_columns, execute_retrying

CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS ingest_jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    graph_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    payload TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 3,
    episode_uuids TEXT NOT NULL DEFAULT '[]',
    result_uuid TEXT,
    last_error TEXT,
    not_before TEXT,
    claimed_by TEXT,
    claim_token TEXT,
    lease_expires_at TEXT,
    created_at TEXT NOT NULL,
    started_at TEXT,
    finished_at TEXT
)
"""

# Exact-match index for placeholder episode uuids. A LIKE '%uuid%' scan over the
# JSON column was both slow and wrong: '%' and '_' inside a uuid would match
# unrelated jobs. ``done`` records per-episode progress so a retried job skips
# write work that already succeeded; ``result_uuid`` maps the placeholder to the
# real episode so delete/cancel can locate it; ``cancelled`` cancels one episode
# without touching the other episodes of the same job.
CREATE_EPISODE_TABLE = """
CREATE TABLE IF NOT EXISTS ingest_job_episodes (
    episode_uuid TEXT PRIMARY KEY,
    job_id INTEGER NOT NULL,
    graph_id TEXT,
    done INTEGER NOT NULL DEFAULT 0,
    cancelled INTEGER NOT NULL DEFAULT 0,
    result_uuid TEXT,
    created_at TEXT NOT NULL
)
"""

# One row per graph currently being written by a process. The expiry lets a
# crashed process's graph become claimable again.
CREATE_GRAPH_LEASES = """
CREATE TABLE IF NOT EXISTS graph_leases (
    graph_id TEXT PRIMARY KEY,
    owner TEXT NOT NULL,
    claim_token TEXT,
    expires_at TEXT NOT NULL
)
"""

# Cross-process exclusive locks. Today only the destructive ``mutation`` lock.
CREATE_INGEST_LOCKS = """
CREATE TABLE IF NOT EXISTS ingest_locks (
    name TEXT PRIMARY KEY,
    owner TEXT NOT NULL,
    expires_at TEXT NOT NULL
)
"""

CREATE_INDEXES = (
    "CREATE INDEX IF NOT EXISTS idx_ingest_jobs_status ON ingest_jobs (status, id)",
    "CREATE INDEX IF NOT EXISTS idx_ingest_jobs_graph ON ingest_jobs (graph_id, status)",
    "CREATE INDEX IF NOT EXISTS idx_ingest_jobs_lease ON ingest_jobs (status, lease_expires_at)",
    "CREATE INDEX IF NOT EXISTS idx_ingest_job_episodes_job ON ingest_job_episodes (job_id)",
    "CREATE INDEX IF NOT EXISTS idx_ingest_job_episodes_graph ON ingest_job_episodes (graph_id)",
)

# Columns added after the first release; ``CREATE TABLE IF NOT EXISTS`` cannot
# add them to an existing database, so startup also runs ALTER TABLE.
JOB_COLUMNS = {
    "claimed_by": "TEXT",
    "claim_token": "TEXT",
    "lease_expires_at": "TEXT",
}
EPISODE_COLUMNS = {
    "graph_id": "TEXT",
    "done": "INTEGER NOT NULL DEFAULT 0",
    "cancelled": "INTEGER NOT NULL DEFAULT 0",
    "result_uuid": "TEXT",
}
GRAPH_LEASE_COLUMNS = {
    "claim_token": "TEXT",
}

LAZY_UPDATE_SQL = (
    "UPDATE ingest_jobs SET status = ?, started_at = NULL, claimed_by = NULL, "
    "claim_token = NULL, lease_expires_at = NULL WHERE status = ?"
)

PENDING_EXISTS_SQL = (
    "SELECT 1 FROM ingest_jobs WHERE status = ? "
    "AND (attempts >= max_attempts OR not_before IS NULL OR not_before <= ?) "
    "UNION ALL SELECT 1 FROM ingest_jobs WHERE status = ? "
    "AND (lease_expires_at IS NULL OR lease_expires_at <= ?) "
    "AND (claimed_by IS NULL OR claimed_by != ?) LIMIT 1"
)

# Selects only jobs whose graph has no live lease and no live running job, so
# another process can never claim a graph that is still being written.
CLAIM_SELECT_SQL = (
    "SELECT j.id, j.graph_id, j.kind, j.payload, j.attempts, j.max_attempts, "
    "j.episode_uuids FROM ingest_jobs j "
    "WHERE j.status = ? AND j.attempts < j.max_attempts "
    "AND (j.not_before IS NULL OR j.not_before <= ?) "
    "AND NOT EXISTS ("
    "SELECT 1 FROM graph_leases g "
    "WHERE g.graph_id = j.graph_id AND g.expires_at > ?) "
    "AND NOT EXISTS ("
    "SELECT 1 FROM ingest_jobs r "
    "WHERE r.graph_id = j.graph_id AND r.status = ? AND r.lease_expires_at > ?) "
    "AND NOT EXISTS ("
    "SELECT 1 FROM ingest_jobs earlier WHERE earlier.graph_id = j.graph_id "
    "AND earlier.id < j.id AND earlier.status IN (?, ?))"
)


async def create_schema(conn: aiosqlite.Connection) -> None:
    """Create queue tables and apply additive migrations on this connection."""
    await execute_retrying(conn, CREATE_TABLE)
    await execute_retrying(conn, CREATE_EPISODE_TABLE)
    await execute_retrying(conn, CREATE_GRAPH_LEASES)
    await execute_retrying(conn, CREATE_INGEST_LOCKS)
    await add_missing_columns(conn, "ingest_jobs", JOB_COLUMNS)
    await add_missing_columns(conn, "ingest_job_episodes", EPISODE_COLUMNS)
    await add_missing_columns(conn, "graph_leases", GRAPH_LEASE_COLUMNS)
    for statement in CREATE_INDEXES:
        await execute_retrying(conn, statement)
    await execute_retrying(
        conn,
        "UPDATE ingest_job_episodes SET graph_id = ("
        "SELECT graph_id FROM ingest_jobs WHERE ingest_jobs.id = ingest_job_episodes.job_id"
        ") WHERE graph_id IS NULL AND EXISTS ("
        "SELECT 1 FROM ingest_jobs WHERE ingest_jobs.id = ingest_job_episodes.job_id"
        ")",
    )
