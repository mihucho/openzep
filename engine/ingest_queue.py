"""Bounded, persistent ingestion queue for every graph write.

Why this exists
---------------
A single ``graphiti.add_episode`` / ``add_episode_bulk`` call fires dozens of
Cypher statements plus vector-index searches at Neo4j. Nothing in the HTTP layer
used to cap how many of those ran at once: ``/sessions/{id}/memory`` used
``BackgroundTasks`` (one unbounded task per request), ``/graph`` awaited the
write inline, and ``/batches/{id}/process`` used a bare ``asyncio.create_task``.
A handful of busy clients was therefore enough to drive a single Neo4j instance
to 100% CPU.

All graph writes now go through this queue:

* ``GRAPH_MAX_CONCURRENT_INGEST`` bounds how many graph-write *jobs* run at the
  same time. The budget is global, not per process: a claim counts the live
  (non-expired lease) ``running`` jobs in SQLite before taking a new one, so N
  processes share N-configured capacity instead of multiplying it. This is
  job-level concurrency only: a single job may still issue many Cypher
  statements internally through graphiti.
* While a graph lease is live, only its owner can claim work for that graph.
  After expiry, already-dispatched graph writes can overlap with the new owner.
* Jobs are stored in SQLite (``ingest_jobs``), so a restart resumes pending work
  instead of silently dropping it after the HTTP 200 was already returned.
* ``GRAPH_INGEST_MAX_PENDING`` gives backpressure: past that the API answers 429
  rather than piling more work onto Neo4j.
* Destructive one-off operations (delete memory / delete graph / delete fact)
  take :meth:`IngestQueue.mutation_slot`, which drains in-flight writes and
  blocks new claims while it holds the mutation lock.

Multi-process contract
----------------------
Several API processes may share one queue database. The guarantees hold across
processes because they live in SQLite, not in process memory:

* A claimed job records ``claimed_by`` (process owner id) and a unique
  ``claim_token`` (fencing token) plus ``lease_expires_at``. Every terminal or
  progress update carries the token; a zero rowcount raises ``ClaimLost``, so a
  process that lost its lease stops issuing writes at the next claim check.
  Cypher already dispatched to Neo4j can still commit.
* Startup and shutdown only recover jobs owned by this process or with an
  expired lease, so a restart never steals work another process is still
  running. Recovery itself requires the lease to be actually expired.
* A ``graph_leases`` row with an owner and expiry serialises jobs of the same
  ``graph_id`` across processes. Claims select only graphs whose lease is free
  or expired, and leases are renewed while the owning job runs.
* An ``ingest_locks`` row named ``mutation`` is a cross-process exclusive lock:
  while it is held every process stops claiming, and a destructive operation
  waits until all running jobs have drained. Each acquisition uses a fresh
  token, and an in-process ``asyncio.Lock`` serialises concurrent callers in
  one process (two coroutines must never both believe they hold it).
* The backlog check and insert in :meth:`IngestQueue.enqueue` share one
  ``BEGIN IMMEDIATE`` transaction, so concurrent processes cannot jointly
  overshoot ``GRAPH_INGEST_MAX_PENDING``.

Delivery is **at-least-once**, not exactly-once: a process that dies after the
graph write committed but before the job/episode progress was recorded may have
that write replayed on retry.

Retention
---------
``done`` / ``cancelled`` jobs and their episode index are pruned after
``KEEP_FINISHED_JOB_SECONDS`` (24h). ``failed`` jobs are kept longer for
troubleshooting (``KEEP_FAILED_JOB_SECONDS``, 7 days) and are additionally
capped at ``MAX_FAILED_JOBS`` newest rows. Cleanup runs after finished jobs and
periodically from the lease renewer, so cancelled-only traffic is cleaned too.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import socket
import sqlite3
import uuid as uuid_lib
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

import aiosqlite

from engine.sqlite_utils import (
    BUSY_TIMEOUT_MS,
    execute_retrying,
    is_busy_error,
    set_wal,
    transaction,
)
from engine.ingest_schema import (
    CLAIM_SELECT_SQL,
    LAZY_UPDATE_SQL,
    PENDING_EXISTS_SQL,
    create_schema,
)
from engine.ingest_types import (
    STATUS_CANCELLED,
    STATUS_DONE,
    STATUS_FAILED,
    STATUS_PENDING,
    STATUS_RUNNING,
    TERMINAL_JOB_STATUSES,
    ClaimLost,
    EpisodeJobStatus,
    EpisodeOutcome,
    Handler,
    IngestJob,
    MutationTimeoutError,
    QueueFullError,
    iso_after as _iso_after,
    notify_episode,
    register_episode_hook,
)
from engine.time_utils import now_iso

logger = logging.getLogger(__name__)

EMPTY_STATS = {"pending": 0, "running": 0, "done": 0, "failed": 0}

CLAIM_BATCH_LIMIT = 100
ATTEMPTS_EXHAUSTED_ERROR = "Ingest job exhausted its attempts before completion"
MUTATION_LOCK_LOST_ERROR = "The mutation lock was lost before the operation completed"
CLEANUP_EVERY = 200
# Client polling happens seconds after the write, so a day of retention is plenty.
KEEP_FINISHED_JOB_SECONDS = 24 * 60 * 60
# Failures are kept longer for operators, but must not grow without bound.
KEEP_FAILED_JOB_SECONDS = 7 * 24 * 60 * 60
# Placeholder -> real uuid mappings outlive their jobs so a client can still
# poll or delete the episode after the job row itself was pruned.
KEEP_EPISODE_ALIAS_SECONDS = 30 * 24 * 60 * 60
MAX_FAILED_JOBS = 10_000
CLEANUP_INTERVAL_SECONDS = 60 * 60
MIN_POLL_INTERVAL_SECONDS = 0.01
# Convenience defaults for direct construction (tests). They mirror the values in
# ``config.Settings``; the application always passes configured values explicitly.
DEFAULT_SHUTDOWN_GRACE_SECONDS = 15.0
# Leases are renewed every LEASE_RENEW_INTERVAL_SECONDS while their owner lives.
JOB_LEASE_SECONDS = 30.0
GRAPH_LEASE_SECONDS = 30.0
MUTATION_LEASE_SECONDS = 30.0
LEASE_RENEW_INTERVAL_SECONDS = 10.0
MUTATION_POLL_INTERVAL_SECONDS = 0.05
MUTATION_LOCK_NAME = "mutation"
# A handler that never returns would hold its job (and mutation_slot drain)
# forever. The queue cancels it and records a retryable timeout instead.
DEFAULT_JOB_TIMEOUT_SECONDS = 300.0
# Destructive operations refuse to wait forever for ingest to drain: the API
# answers 409 instead of blocking a DELETE indefinitely.
DEFAULT_DRAIN_TIMEOUT_SECONDS = 60.0


@dataclass(frozen=True, kw_only=True)
class EnqueueSpec:
    """Describe a graph-write job and its optional episode index."""

    kind: str
    graph_id: str
    payload: dict[str, Any]
    episode_uuids: list[str] | None = None


class IngestQueue:
    """Persistent, bounded queue of graph-write jobs."""

    def __init__(
        self,
        *,
        db_path: str,
        graphiti: Any,
        concurrency: int,
        poll_interval: float,
        max_pending: int,
        max_attempts: int,
        retry_backoff_seconds: float,
        retryable: Callable[[BaseException], bool] | None = None,
        job_timeout_seconds: float = DEFAULT_JOB_TIMEOUT_SECONDS,
        drain_timeout_seconds: float = DEFAULT_DRAIN_TIMEOUT_SECONDS,
    ) -> None:
        self._db_path = db_path
        self._graphiti = graphiti
        self._concurrency = max(1, int(concurrency))
        self._poll_interval = max(MIN_POLL_INTERVAL_SECONDS, float(poll_interval))
        self._max_pending = max(1, int(max_pending))
        self._max_attempts = max(1, int(max_attempts))
        self._retry_backoff_seconds = max(0.0, float(retry_backoff_seconds))
        self._retryable = retryable
        self._job_timeout_seconds = max(0.0, float(job_timeout_seconds))
        self._drain_timeout_seconds = max(0.0, float(drain_timeout_seconds))
        self._owner_id = self._new_owner_id()

        self._conn: aiosqlite.Connection | None = None
        self._renew_conn: aiosqlite.Connection | None = None
        self._db_lock = asyncio.Lock()
        self._workers: list[asyncio.Task[None]] = []
        self._renewer: asyncio.Task[None] | None = None
        self._running = False
        self._wakeup = asyncio.Event()
        self._in_flight = 0
        self._idle = asyncio.Event()
        self._idle.set()
        # In-process mutation callers share _owner_id, so they need an asyncio lock.
        self._mutation_inproc = asyncio.Lock()
        self._mutation_token: str | None = None
        # Exact claims this process is executing; the heartbeat renews only these.
        self._active_claims: dict[int, tuple[str, str]] = {}
        self._finished_since_cleanup = 0
        self._last_cleanup = 0.0

    @staticmethod
    def _new_owner_id() -> str:
        """Return a process-unique owner id for job and lease fencing."""
        return f"{socket.gethostname()}:{os.getpid()}:{uuid_lib.uuid4().hex}"

    @property
    def owner_id(self) -> str:
        """This queue instance's owner id (also prefixes every claim token)."""
        return self._owner_id

    @property
    def in_flight(self) -> int:
        """Number of jobs this process is currently executing."""
        return self._in_flight

    # ── lifecycle ────────────────────────────────────────────────────────────

    async def start(self) -> None:
        """Open the SQLite store, recover expired jobs, and launch workers."""
        async with AsyncExitStack() as startup:
            conn = await startup.enter_async_context(
                aiosqlite.connect(self._db_path, isolation_level=None)
            )
            conn.row_factory = aiosqlite.Row
            await conn.execute(f"PRAGMA busy_timeout={BUSY_TIMEOUT_MS}")
            await set_wal(conn)
            await create_schema(conn)
            # Only jobs we own or whose lease already expired may be replayed; a
            # sibling process's live job must keep running.
            recovered = await self._recover_jobs(conn)
            await conn.commit()
            # The heartbeat uses its own connection so a claim holding the write
            # lock (BEGIN IMMEDIATE) cannot starve lease renewal.
            renew_conn = await startup.enter_async_context(
                aiosqlite.connect(self._db_path, isolation_level=None)
            )
            renew_conn.row_factory = aiosqlite.Row
            await renew_conn.execute(f"PRAGMA busy_timeout={BUSY_TIMEOUT_MS}")
            startup.pop_all()
        self._conn = conn
        self._renew_conn = renew_conn

        self._running = True
        self._workers = [
            asyncio.create_task(self._worker(index), name=f"ingest-worker-{index}")
            for index in range(self._concurrency)
        ]
        self._renewer = asyncio.create_task(self._renew_leases(), name="ingest-lease-renewer")
        logger.info(
            "Ingest queue started: path=%s concurrency=%s max_pending=%s recovered=%s",
            self._db_path,
            self._concurrency,
            self._max_pending,
            recovered,
        )

    async def stop(self, grace_seconds: float = DEFAULT_SHUTDOWN_GRACE_SECONDS) -> None:
        """Stop claiming new work, let running jobs finish, then park our own rest."""
        self._running = False
        self._wakeup.set()
        if self._workers:
            _done, pending = await asyncio.wait(self._workers, timeout=max(0.0, grace_seconds))
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*self._workers, return_exceptions=True)
        self._workers = []
        renewer = self._renewer
        self._renewer = None
        if renewer is not None:
            renewer.cancel()
            await asyncio.gather(renewer, return_exceptions=True)

        conn = self._conn
        self._conn = None
        if conn is not None:
            async with self._db_lock:
                async with transaction(conn):
                    await self._park_running_owner_unlocked(conn)
                    await conn.execute(
                        "DELETE FROM graph_leases WHERE owner = ?", (self._owner_id,)
                    )
                    await conn.execute(
                        "DELETE FROM ingest_locks WHERE owner = ?", (self._owner_id,)
                    )
            await conn.close()

        renew_conn = self._renew_conn
        self._renew_conn = None
        if renew_conn is not None:
            await renew_conn.close()

        self._mutation_token = None
        self._active_claims.clear()
        logger.info("Ingest queue stopped (parked this process's running jobs back to pending)")

    async def _recover_jobs(self, conn: aiosqlite.Connection) -> int:
        """Park running jobs this process owned or whose lease already expired."""
        now = now_iso()
        async with transaction(conn):
            recovered = await self._park_running_expired_unlocked(conn, now)
            # Leases from dead processes must not block claims for longer than needed.
            await conn.execute("DELETE FROM graph_leases WHERE expires_at <= ?", (now,))
            await conn.execute("DELETE FROM ingest_locks WHERE expires_at <= ?", (now,))
        return recovered

    async def _park_running_expired_unlocked(
        self, conn: aiosqlite.Connection, now: str, *, exclude_owner: str | None = None
    ) -> int:
        """Park ``running`` jobs whose lease is missing or expired.

        ``exclude_owner`` protects jobs this process is still executing: a
        delayed renewal must not make us steal our own in-flight work.
        """
        sql = LAZY_UPDATE_SQL + " AND (lease_expires_at IS NULL OR lease_expires_at <= ?)"
        params: list[Any] = [STATUS_PENDING, STATUS_RUNNING, now]
        if exclude_owner is not None:
            sql += " AND (claimed_by IS NULL OR claimed_by != ?)"
            params.append(exclude_owner)
        cursor = await conn.execute(sql, tuple(params))
        recovered = cursor.rowcount or 0
        await cursor.close()
        return recovered

    async def _park_running_owner_unlocked(self, conn: aiosqlite.Connection) -> int:
        """Park every ``running`` job owned by this process (shutdown path)."""
        cursor = await conn.execute(
            LAZY_UPDATE_SQL + " AND claimed_by = ?",
            (STATUS_PENDING, STATUS_RUNNING, self._owner_id),
        )
        parked = cursor.rowcount or 0
        await cursor.close()
        return parked

    async def _park_orphaned_own_jobs_unlocked(
        self, conn: aiosqlite.Connection, *, only_expired: bool = False
    ) -> int:
        """Park this process's running jobs that no worker is executing.

        ``_park_running_expired_unlocked(exclude_owner=...)`` deliberately never
        touches our own jobs, so an abandoned handler (for example after a lost
        progress row or a cancelled worker) would keep its graph leased and make
        the drain wait forever. ``_active_claims`` is the authoritative record of
        what this process is executing, so anything else owned by us is orphaned.

        ``only_expired`` is used by the heartbeat, which does not hold
        ``_db_lock`` and therefore may race a just-committed, not-yet-registered
        claim; the fresh lease keeps that job safe.
        """
        active_ids = tuple(self._active_claims)
        sql = LAZY_UPDATE_SQL + " AND claimed_by = ?"
        params: list[Any] = [STATUS_PENDING, STATUS_RUNNING, self._owner_id]
        if only_expired:
            sql += " AND (lease_expires_at IS NULL OR lease_expires_at <= ?)"
            params.append(now_iso())
        if active_ids:
            placeholders = ", ".join("?" for _ in active_ids)
            sql += f" AND id NOT IN ({placeholders})"
            params.extend(active_ids)
        cursor = await conn.execute(sql, tuple(params))
        parked = cursor.rowcount or 0
        await cursor.close()
        return parked

    async def _live_running_count_unlocked(
        self, conn: aiosqlite.Connection, now: str
    ) -> int:
        """Count running jobs with a live lease across every process."""
        cursor = await conn.execute(
            "SELECT COUNT(*) AS c FROM ingest_jobs "
            "WHERE status = ? AND lease_expires_at > ?",
            (STATUS_RUNNING, now),
        )
        row = await cursor.fetchone()
        await cursor.close()
        return int(row["c"] if row else 0)

    async def _renew_leases(self) -> None:
        """Extend the leases of every job and lock this process still owns."""
        loop = asyncio.get_running_loop()
        while self._running:
            try:
                await asyncio.sleep(LEASE_RENEW_INTERVAL_SECONDS)
                await self._renew_own_leases()
                if loop.time() - self._last_cleanup >= CLEANUP_INTERVAL_SECONDS:
                    await self._cleanup_finished(force=True)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("ingest lease renewal failed")

    async def _renew_own_leases(self) -> None:
        """Renew this process's exact claims, never a claim we have lost.

        The old blanket ``WHERE claimed_by = <owner>`` renewal kept a job alive
        after another process had taken over its token. Each active claim is now
        renewed by ``(job id, claim_token)``; a zero rowcount means the claim was
        replaced, so the heartbeat stops renewing it and its graph lease expires.
        """
        conn = self._renew_conn
        if conn is None:
            return
        job_expiry = _iso_after(JOB_LEASE_SECONDS)
        graph_expiry = _iso_after(GRAPH_LEASE_SECONDS)
        for job_id, (claim_token, graph_id) in list(self._active_claims.items()):
            renewed = await self._renew_job_lease(
                conn,
                job_id=job_id,
                claim_token=claim_token,
                graph_id=graph_id,
                job_expiry=job_expiry,
                graph_expiry=graph_expiry,
            )
            if not renewed and self._active_claims.get(job_id) == (claim_token, graph_id):
                self._active_claims.pop(job_id, None)
        # Recover jobs this process owns but no worker executes, even when no
        # new claim happens (for example after a lost progress row abandoned a
        # handler). Only expired leases are parked here: this runs without
        # ``_db_lock``, so a freshly committed claim may not be registered in
        # ``_active_claims`` yet, and its live lease must protect it.
        await self._park_orphaned_own_jobs_unlocked(conn, only_expired=True)
        await self._renew_mutation_lease(conn)

    async def _renew_job_lease(
        self,
        conn: aiosqlite.Connection,
        *,
        job_id: int,
        claim_token: str,
        graph_id: str,
        job_expiry: str,
        graph_expiry: str,
    ) -> bool:
        """Renew one job claim and its graph lease; ``False`` when the claim is gone."""
        cursor = await execute_retrying(
            conn,
            "UPDATE ingest_jobs SET lease_expires_at = ? "
            "WHERE id = ? AND status = ? AND claim_token = ?",
            (job_expiry, job_id, STATUS_RUNNING, claim_token),
        )
        renewed = (cursor.rowcount or 0) > 0
        await cursor.close()
        if not renewed:
            return False
        # Re-create the graph lease when it is missing (for example after a
        # cleanup removed an expired row) but never steal a live lease from
        # another claim: the conditional upsert only updates our own token.
        cursor = await execute_retrying(
            conn,
            "INSERT INTO graph_leases (graph_id, owner, claim_token, expires_at) "
            "SELECT ?, ?, ?, ? FROM ingest_jobs WHERE id = ? AND status = ? AND claim_token = ? "
            "ON CONFLICT(graph_id) DO UPDATE SET expires_at = excluded.expires_at "
            "WHERE graph_leases.owner = excluded.owner "
            "AND graph_leases.claim_token = excluded.claim_token",
            (graph_id, self._owner_id, claim_token, graph_expiry, job_id, STATUS_RUNNING, claim_token),
        )
        await cursor.close()
        return True

    async def _renew_mutation_lease(self, conn: aiosqlite.Connection) -> None:
        """Renew this process's mutation lock, or stop renewing a lost one."""
        token = self._mutation_token
        if token is None:
            return
        cursor = await execute_retrying(
            conn,
            "UPDATE ingest_locks SET expires_at = ? WHERE name = ? AND owner = ?",
            (_iso_after(MUTATION_LEASE_SECONDS), MUTATION_LOCK_NAME, token),
        )
        renewed = (cursor.rowcount or 0) > 0
        await cursor.close()
        if not renewed and self._mutation_token == token:
            # The lock was replaced/expired: stop renewing so the operation
            # is failed (409) instead of silently continuing without it.
            self._mutation_token = None

    # ── public API ───────────────────────────────────────────────────────────

    async def enqueue(
        self,
        *,
        kind: str,
        graph_id: str,
        payload: dict[str, Any],
        episode_uuids: list[str] | None = None,
    ) -> int:
        """Persist a job and wake a worker. Raises ``QueueFullError`` past the cap.

        The backlog count and the insert share one ``BEGIN IMMEDIATE``
        transaction, so two processes cannot both observe free capacity and
        jointly exceed ``GRAPH_INGEST_MAX_PENDING``.
        """
        (job_id,) = await self.enqueue_many([
            EnqueueSpec(
                kind=kind, graph_id=graph_id, payload=payload, episode_uuids=episode_uuids
            )
        ])
        return job_id

    async def enqueue_many(self, jobs: list[EnqueueSpec]) -> list[int]:
        """Persist all jobs atomically, returning their IDs in input order.

        Reuse live single-episode jobs and raise ``QueueFullError`` if the new
        jobs would exceed the backlog cap. Wake workers after commit.
        """
        if not jobs:
            return []
        prepared_jobs = [
            (job, [str(uid) for uid in (job.episode_uuids or [])]) for job in jobs
        ]
        seen_uuids: set[str] = set()
        for episode_uuid in (uid for _, uuids in prepared_jobs for uid in uuids):
            if episode_uuid in seen_uuids:
                raise ValueError(f"duplicate episode uuid in enqueue request: {episode_uuid}")
            seen_uuids.add(episode_uuid)
        conn = self._require_conn()
        created_at = now_iso()
        job_ids: list[int] = []
        async with self._db_lock:
            async with transaction(conn):
                backlog = await self._backlog_unlocked(conn)
                # Rows inserted in this transaction also participate in deduplication.
                for job, uuids in prepared_jobs:
                    job_id = await self._idempotent_job_unlocked(
                        conn, uuids, kind=job.kind, graph_id=job.graph_id
                    )
                    if job_id is not None:
                        job_ids.append(job_id)
                        continue
                    backlog += 1 + len(uuids)
                    self._check_backlog(backlog)
                    job_ids.append(await self._insert_new_job_unlocked(
                        conn, job=job, uuids=uuids, created_at=created_at,
                    ))
        self._wakeup.set()
        return job_ids

    async def _idempotent_job_unlocked(
        self,
        conn: aiosqlite.Connection,
        uuids: list[str],
        *,
        kind: str,
        graph_id: str,
    ) -> int | None:
        """Return an existing live job for a single placeholder, or ``None``."""
        if len(uuids) != 1:
            return None
        # A recovery sweep (or a retry) may submit the same placeholder uuid
        # while its previous job is still pending/running. Returning that job
        # keeps recovery idempotent across processes instead of creating a
        # second job that could write the episode twice.
        existing = await self._live_job_for_episode_unlocked(conn, uuids[0])
        if existing is None:
            return None
        existing_id, existing_kind, existing_graph = existing
        if existing_kind != kind or existing_graph != graph_id:
            raise ValueError(
                f"episode {uuids[0]} already belongs to live job "
                f"{existing_id} ({existing_kind}, {existing_graph})"
            )
        return existing_id

    def _check_backlog(self, projected_backlog: int) -> None:
        if projected_backlog > self._max_pending:
            raise QueueFullError(
                f"Ingestion backlog would exceed {self._max_pending} work units "
                f"({projected_backlog} including this job); retry later"
            )

    async def _insert_new_job_unlocked(
        self,
        conn: aiosqlite.Connection,
        *,
        job: EnqueueSpec,
        uuids: list[str],
        created_at: str,
    ) -> int:
        """Insert a job and index its episode uuids."""
        job_id = await self._insert_job_unlocked(
            conn,
            kind=job.kind,
            graph_id=job.graph_id,
            payload=job.payload,
            uuids=uuids,
            created_at=created_at,
        )
        await self._insert_episode_rows_unlocked(
            conn, job_id=job_id, graph_id=job.graph_id, uuids=uuids, created_at=created_at
        )
        return job_id

    async def _live_job_for_episode_unlocked(
        self, conn: aiosqlite.Connection, episode_uuid: str
    ) -> tuple[int, str, str] | None:
        """Return ``(job_id, kind, graph_id)`` for a pending/running job."""
        cursor = await conn.execute(
            "SELECT e.job_id, j.kind, j.graph_id FROM ingest_job_episodes e "
            "JOIN ingest_jobs j ON j.id = e.job_id "
            "WHERE e.episode_uuid = ? AND j.status IN (?, ?) "
            "ORDER BY j.id DESC LIMIT 1",
            (episode_uuid, STATUS_PENDING, STATUS_RUNNING),
        )
        row = await cursor.fetchone()
        await cursor.close()
        if row is None:
            return None
        return int(row["job_id"]), row["kind"], row["graph_id"]

    async def _insert_job_unlocked(
        self,
        conn: aiosqlite.Connection,
        *,
        kind: str,
        graph_id: str,
        payload: dict[str, Any],
        uuids: list[str],
        created_at: str,
    ) -> int:
        cursor = await conn.execute(
            "INSERT INTO ingest_jobs "
            "(graph_id, kind, payload, status, max_attempts, episode_uuids, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                graph_id,
                kind,
                json.dumps(payload, ensure_ascii=False),
                STATUS_PENDING,
                self._max_attempts,
                json.dumps(uuids),
                created_at,
            ),
        )
        job_id = int(cursor.lastrowid or 0)
        await cursor.close()
        return job_id

    async def _insert_episode_rows_unlocked(
        self,
        conn: aiosqlite.Connection,
        *,
        job_id: int,
        graph_id: str,
        uuids: list[str],
        created_at: str,
    ) -> None:
        # A placeholder that is re-enqueued (a 429 rollback reuses the same uuid)
        # keeps its progress: ``done`` / ``cancelled`` / ``result_uuid`` are
        # never reset, so a retry does not rewrite an episode already written.
        # The row is re-pointed at the newest job so progress and cancellation
        # lookups (both keyed by job id) see the current owner.
        for episode_uuid in uuids:
            await conn.execute(
                "INSERT INTO ingest_job_episodes "
                "(episode_uuid, job_id, graph_id, done, cancelled, result_uuid, created_at) "
                "VALUES (?, ?, ?, 0, 0, NULL, ?) "
                "ON CONFLICT(episode_uuid) DO UPDATE SET "
                "job_id = excluded.job_id, graph_id = excluded.graph_id",
                (episode_uuid, job_id, graph_id, created_at),
            )

    async def stats(self) -> dict[str, int]:
        """Return queue depth per status (used by ``/healthz``)."""
        conn = self._conn
        if conn is None:
            return dict(EMPTY_STATS)
        async with self._db_lock:
            cursor = await conn.execute(
                "SELECT status, COUNT(*) AS c FROM ingest_jobs GROUP BY status"
            )
            rows = await cursor.fetchall()
            await cursor.close()
        counts = {row["status"]: int(row["c"]) for row in rows}
        return {
            "pending": counts.get(STATUS_PENDING, 0),
            "running": counts.get(STATUS_RUNNING, 0),
            "done": counts.get(STATUS_DONE, 0),
            "failed": counts.get(STATUS_FAILED, 0),
        }

    async def lookup_episode_job(self, episode_uuid: str) -> EpisodeJobStatus | None:
        """Return the durable per-episode status of a queued episode uuid."""
        conn = self._conn
        if conn is None or not episode_uuid:
            return None
        async with self._db_lock:
            cursor = await conn.execute(
                "SELECT j.status AS job_status, j.kind AS job_kind, j.last_error, "
                "j.result_uuid AS job_result_uuid, j.payload, "
                "e.done, e.cancelled, e.result_uuid AS episode_result_uuid "
                "FROM ingest_job_episodes e LEFT JOIN ingest_jobs j ON j.id = e.job_id "
                "WHERE e.episode_uuid = ?",
                (episode_uuid,),
            )
            row = await cursor.fetchone()
            await cursor.close()
        if row is None:
            return None
        if row["job_status"] is None and not row["done"] and not row["cancelled"]:
            # The mapping outlived its job but never reached a terminal state;
            # there is nothing useful to report.
            return None
        status = self._episode_status(row)
        # Only a genuinely failed episode carries an error: a partially successful
        # job reports success for the episodes it already wrote.
        error = row["last_error"] if status == STATUS_FAILED else None
        result_uuid = row["episode_result_uuid"]
        if result_uuid is None and status == STATUS_DONE:
            result_uuid = row["job_result_uuid"]
        payload = json.loads(row["payload"] or "{}")
        episode = next(
            (item for item in payload.get("episodes", []) if item.get("uuid") == episode_uuid),
            None,
        )
        return EpisodeJobStatus(
            status=status,
            error=error,
            result_uuid=result_uuid,
            episode=episode,
            graph_id=payload.get("graph_id"),
            kind=row["job_kind"],
            batch_id=payload.get("batch_id"),
            item_id=payload.get("item_id"),
        )

    @staticmethod
    def _episode_status(row: aiosqlite.Row) -> str:
        """Derive one episode's effective status from job + episode columns."""
        if row["cancelled"]:
            return STATUS_CANCELLED
        if row["done"]:
            return STATUS_DONE
        return row["job_status"]

    async def cancel_episode(self, episode_uuid: str) -> dict[str, Any] | None:
        """Cancel one episode of a not-yet-started job.

        Cancelling a pending episode never cancels its siblings: only when every
        episode of the job is cancelled does the job itself become ``cancelled``.
        A ``running`` episode is refused (``cancelled: False``) because the
        worker may already be inside ``add_episode``; the caller must report
        that truthfully instead of pretending the write stopped.
        """
        conn = self._conn
        if conn is None or not episode_uuid:
            return None
        async with self._db_lock:
            # BEGIN IMMEDIATE takes the write lock before the status read, so a
            # concurrent claim cannot slip between "still pending" and the
            # cancellation update. Without it a claimed job could end up both
            # ``cancelled`` and ``done``.
            async with transaction(conn):
                result = await self._cancel_episode_unlocked(conn, episode_uuid)
        if result is None:
            return None
        if result.get("cancelled"):
            notify_episode(episode_uuid, EpisodeOutcome(STATUS_CANCELLED))
            await self._cancel_batch_item_if_needed(result)
        # Cancelled jobs are terminal but never reach _finish/_fail, so trigger
        # retention from here as well.
        await self._cleanup_finished_safely(force=True)
        return result

    async def _cancel_batch_item_if_needed(self, result: dict[str, Any]) -> None:
        """Move a cancelled ``batch_item`` job's item to its terminal state.

        Without this the item (and therefore the batch) stays ``processing``
        because the handler never runs for a cancelled job.
        """
        if result.get("kind") != "batch_item":
            return
        payload = result.get("payload") or {}
        batch_id = payload.get("batch_id")
        item_id = payload.get("item_id")
        if not batch_id or not item_id:
            return
        from engine import zep_batches  # local import avoids a module cycle

        try:
            await zep_batches.mark_item_cancelled(batch_id, item_id)
        except Exception:
            # Cancellation itself already succeeded; startup recovery repairs an
            # item whose durable state could not be written here.
            logger.exception(
                "could not mark batch item %s of batch %s cancelled",
                item_id,
                batch_id,
            )

    @staticmethod
    def _cancel_result(
        job_id: int,
        status: str,
        *,
        job_kind: str,
        job_payload: dict[str, Any],
        cancelled: bool,
    ) -> dict[str, Any]:
        """Build the per-episode cancellation result returned to the router."""
        return {
            "id": job_id,
            "status": status,
            "cancelled": cancelled,
            "kind": job_kind,
            "payload": job_payload,
        }

    async def _episode_job_row_unlocked(
        self, conn: aiosqlite.Connection, episode_uuid: str
    ) -> aiosqlite.Row | None:
        """Load the job row that currently owns ``episode_uuid``."""
        cursor = await conn.execute(
            "SELECT j.id, j.status, j.kind, j.payload, e.done, e.cancelled "
            "FROM ingest_job_episodes e "
            "JOIN ingest_jobs j ON j.id = e.job_id WHERE e.episode_uuid = ?",
            (episode_uuid,),
        )
        row = await cursor.fetchone()
        await cursor.close()
        return row

    async def _cancel_episode_row_unlocked(
        self, conn: aiosqlite.Connection, episode_uuid: str, job_id: int
    ) -> bool:
        """Mark one episode cancelled; ``False`` when it was already written."""
        cursor = await conn.execute(
            "UPDATE ingest_job_episodes SET cancelled = 1 "
            "WHERE episode_uuid = ? AND job_id = ? AND done = 0 AND cancelled = 0",
            (episode_uuid, job_id),
        )
        changed = (cursor.rowcount or 0) == 1
        await cursor.close()
        return changed

    async def _cancel_job_if_all_episodes_cancelled_unlocked(
        self, conn: aiosqlite.Connection, job_id: int
    ) -> bool:
        """Cancel the job when every episode is cancelled; ``False`` otherwise."""
        cursor = await conn.execute(
            "SELECT COUNT(*) AS c FROM ingest_job_episodes "
            "WHERE job_id = ? AND cancelled = 0",
            (job_id,),
        )
        remaining = int((await cursor.fetchone())["c"])
        await cursor.close()
        if remaining:
            return False
        cursor = await conn.execute(
            "UPDATE ingest_jobs SET status = ?, finished_at = ? "
            "WHERE id = ? AND status = ?",
            (STATUS_CANCELLED, now_iso(), job_id, STATUS_PENDING),
        )
        cancelled = (cursor.rowcount or 0) == 1
        await cursor.close()
        return cancelled

    async def _cancel_episode_unlocked(
        self, conn: aiosqlite.Connection, episode_uuid: str
    ) -> dict[str, Any] | None:
        """Cancel one episode inside an open write transaction."""
        row = await self._episode_job_row_unlocked(conn, episode_uuid)
        if row is None:
            return None
        job_id = int(row["id"])
        job_kind = row["kind"]
        job_payload = json.loads(row["payload"] or "{}")
        if row["status"] != STATUS_PENDING:
            return self._cancel_result(
                job_id,
                row["status"],
                job_kind=job_kind,
                job_payload=job_payload,
                cancelled=row["status"] == STATUS_CANCELLED,
            )
        if row["cancelled"]:
            # Idempotent repeat: this episode was already cancelled and the job
            # is still pending because siblings remain.
            return self._cancel_result(
                job_id,
                STATUS_PENDING,
                job_kind=job_kind,
                job_payload=job_payload,
                cancelled=True,
            )
        if not await self._cancel_episode_row_unlocked(conn, episode_uuid, job_id):
            status = STATUS_DONE if row["done"] else STATUS_RUNNING
            return self._cancel_result(
                job_id,
                status,
                job_kind=job_kind,
                job_payload=job_payload,
                cancelled=False,
            )
        all_cancelled = await self._cancel_job_if_all_episodes_cancelled_unlocked(
            conn, job_id
        )
        return self._cancel_result(
            job_id,
            STATUS_CANCELLED if all_cancelled else STATUS_PENDING,
            job_kind=job_kind,
            job_payload=job_payload,
            cancelled=True,
        )

    async def forget_episode(self, episode_uuid: str) -> None:
        """Remove or cancel a placeholder's row after its episode was deleted.

        A job that is still pending/running may be retried; deleting the row
        would make the retry treat the deleted episode as unwritten and recreate
        it. Keep the row as ``cancelled`` in that case, and delete it only when
        the owning job is terminal.
        """
        conn = self._conn
        if conn is None or not episode_uuid:
            return
        async with self._db_lock:
            async with transaction(conn):
                cursor = await conn.execute(
                    "SELECT j.status FROM ingest_job_episodes e "
                    "JOIN ingest_jobs j ON j.id = e.job_id WHERE e.episode_uuid = ?",
                    (episode_uuid,),
                )
                row = await cursor.fetchone()
                await cursor.close()
                if row is not None and row["status"] in (
                    STATUS_PENDING,
                    STATUS_RUNNING,
                ):
                    await conn.execute(
                        "UPDATE ingest_job_episodes SET cancelled = 1 "
                        "WHERE episode_uuid = ?",
                        (episode_uuid,),
                    )
                else:
                    await conn.execute(
                        "DELETE FROM ingest_job_episodes WHERE episode_uuid = ?",
                        (episode_uuid,),
                    )

    async def forget_graph_episodes(self, graph_id: str) -> None:
        """Delete terminal episode mappings for a graph after its episodes were removed."""
        conn = self._conn
        if conn is None:
            return
        async with self._db_lock:
            await self._forget_graph_episodes_unlocked(conn, graph_id)

    async def _forget_graph_episodes_unlocked(
        self, conn: aiosqlite.Connection, graph_id: str
    ) -> None:
        """Remove a graph's mappings that no live job still owns."""
        await conn.execute(
            "DELETE FROM ingest_job_episodes WHERE graph_id = ? AND job_id NOT IN ("
            "SELECT id FROM ingest_jobs WHERE status IN (?, ?))",
            (graph_id, STATUS_PENDING, STATUS_RUNNING),
        )

    @asynccontextmanager
    async def mutation_slot(
        self, *, cancel_graph: str | None = None, forget_episodes: bool = False
    ):
        """Run one destructive operation exclusively against ingest workers.

        The SQLite lock stops every process from claiming while held.
        ``cancel_graph`` cancels that graph's pending jobs after the running
        work drains, so a retry parked during the drain cannot rewrite the
        graph after the delete. Whole-graph deletes can also forget terminal
        mappings after cancellation. A lost lock fails the request (409).
        """
        if self._conn is None:
            yield
            return
        async with self._mutation_inproc:
            token = self._new_owner_id()
            acquired = False
            loop = asyncio.get_running_loop()
            deadline = loop.time() + self._drain_timeout_seconds
            timeout_ctx = asyncio.timeout(self._drain_timeout_seconds)
            try:
                await self._acquire_mutation_lock(token, deadline)
                acquired = True
                # Only publish the token once the lock row exists: the renewer
                # treats a non-null token as "renew this row", and publishing it
                # early would make it clear the token when no row exists yet.
                self._mutation_token = token
                # Drain first, then run the body. Pending jobs cannot be claimed
                # while the mutation lock is held, so cancel them only after the
                # body succeeds; cancelling before a failed body would drop
                # writes for a delete that never happened.
                await self._wait_for_ingest_drain(deadline, token=token)
                async with timeout_ctx:
                    yield
                if cancel_graph is not None:
                    await self._cancel_pending_for_graph(
                        cancel_graph, token=token, forget_episodes=forget_episodes
                    )
            except TimeoutError as exc:
                if timeout_ctx.expired():
                    raise MutationTimeoutError(
                        "Timed out while the destructive operation was running; "
                        "it cannot report success"
                    ) from exc
                raise
            finally:
                lost = await self._finish_mutation_slot(token, acquired)
            if lost:
                raise MutationTimeoutError(
                    "The mutation lock was lost while the destructive operation "
                    "was running; the operation cannot report success"
                )

    async def _finish_mutation_slot(self, token: str, acquired: bool) -> bool:
        """Release the mutation lock and report whether it was lost mid-way."""
        lost = acquired and self._mutation_token != token
        if acquired and not lost and self._conn is not None:
            lost = not await self._holds_mutation_lock(token)
        self._mutation_token = None
        if acquired:
            await self._release_mutation_lock(token)
        return lost

    async def _holds_mutation_lock(self, token: str) -> bool:
        """Whether ``token`` still owns the mutation lock row."""
        conn = self._conn
        if conn is None:
            return False
        async with self._db_lock:
            return await self._holds_mutation_lock_unlocked(conn, token)

    async def _holds_mutation_lock_unlocked(
        self, conn: aiosqlite.Connection, token: str
    ) -> bool:
        """Check mutation ownership and expiry on the caller's connection."""
        async with conn.execute(
            "SELECT 1 FROM ingest_locks WHERE name = ? AND owner = ? AND expires_at > ?",
            (MUTATION_LOCK_NAME, token, now_iso()),
        ) as cursor:
            return await cursor.fetchone() is not None

    async def _cancel_pending_for_graph(
        self, graph_id: str, *, token: str, forget_episodes: bool = False
    ) -> int:
        """Cancel every pending job of ``graph_id`` while the mutation lock is held.

        Running jobs are left to :meth:`_wait_for_ingest_drain`; only jobs that
        have not started can still be prevented from writing after the delete.
        """
        conn = self._conn
        if conn is None:
            raise MutationTimeoutError(MUTATION_LOCK_LOST_ERROR)
        async with self._db_lock:
            async with transaction(conn):
                if not await self._holds_mutation_lock_unlocked(conn, token):
                    raise MutationTimeoutError(MUTATION_LOCK_LOST_ERROR)
                result = await self._cancel_pending_jobs_unlocked(conn, graph_id)
                if forget_episodes:
                    await self._forget_graph_episodes_unlocked(conn, graph_id)
        cancelled_jobs, cancelled_items, done_episodes, cancelled_episodes = result
        # Publish completion outcomes: the episodes of a cancelled
        # pending job never reach _finish/_fail, so no hook would fire for them.
        for episode_uuid in done_episodes:
            notify_episode(episode_uuid, EpisodeOutcome(STATUS_DONE))
        for episode_uuid in cancelled_episodes:
            notify_episode(episode_uuid, EpisodeOutcome(STATUS_CANCELLED))
        await self._cancel_batch_items(cancelled_items)
        self._wakeup.set()
        return cancelled_jobs

    async def _cancel_pending_jobs_unlocked(
        self, conn: aiosqlite.Connection, graph_id: str
    ) -> tuple[int, list[tuple[str, str]], list[str], list[str]]:
        """Cancel pending jobs in the transaction and collect notification data."""
        cancelled_items: list[tuple[str, str]] = []
        cancelled_episodes: list[str] = []
        done_episodes: list[str] = []
        cancelled_jobs = 0
        cursor = await conn.execute(
            "SELECT id, kind, payload FROM ingest_jobs "
            "WHERE graph_id = ? AND status = ?",
            (graph_id, STATUS_PENDING),
        )
        rows = await cursor.fetchall()
        await cursor.close()
        for row in rows:
            cursor = await conn.execute(
                "UPDATE ingest_jobs SET status = ?, finished_at = ? "
                "WHERE id = ? AND status = ?",
                (STATUS_CANCELLED, now_iso(), row["id"], STATUS_PENDING),
            )
            changed = (cursor.rowcount or 0) == 1
            await cursor.close()
            if not changed:
                continue
            cancelled_jobs += 1
            cursor = await conn.execute(
                "SELECT episode_uuid, done FROM ingest_job_episodes WHERE job_id = ?",
                (row["id"],),
            )
            episode_rows = await cursor.fetchall()
            await cursor.close()
            for episode_row in episode_rows:
                if episode_row["done"]:
                    done_episodes.append(episode_row["episode_uuid"])
                else:
                    cancelled_episodes.append(episode_row["episode_uuid"])
            await conn.execute(
                "UPDATE ingest_job_episodes SET cancelled = 1 "
                "WHERE job_id = ? AND done = 0",
                (row["id"],),
            )
            if row["kind"] == "batch_item":
                payload = json.loads(row["payload"] or "{}")
                batch_id = payload.get("batch_id")
                item_id = payload.get("item_id")
                if batch_id and item_id:
                    cancelled_items.append((batch_id, item_id))
        return cancelled_jobs, cancelled_items, done_episodes, cancelled_episodes

    async def _cancel_batch_items(self, items: list[tuple[str, str]]) -> None:
        """Mark cancelled batch items in the durable batch store."""
        if not items:
            return
        from engine import zep_batches  # local import avoids a module cycle

        for batch_id, item_id in items:
            try:
                await zep_batches.mark_item_cancelled(batch_id, item_id)
            except Exception:
                logger.exception(
                    "could not mark cancelled batch item %s of batch %s",
                    item_id,
                    batch_id,
                )

    # ── worker internals ─────────────────────────────────────────────────────

    def _require_conn(self) -> aiosqlite.Connection:
        conn = self._conn
        if conn is None:
            raise RuntimeError("Ingest queue is not running")
        return conn

    async def _backlog_unlocked(self, conn: aiosqlite.Connection) -> int:
        """Count one work unit per live job and per episode it carries."""
        cursor = await conn.execute(
            "SELECT COUNT(*) + COALESCE(SUM(json_array_length(episode_uuids)), 0) AS c "
            "FROM ingest_jobs WHERE status IN (?, ?)",
            (STATUS_PENDING, STATUS_RUNNING),
        )
        row = await cursor.fetchone()
        await cursor.close()
        return int(row["c"] if row else 0)

    async def _worker(self, index: int) -> None:
        logger.debug("ingest worker %s online", index)
        while self._running:
            job = await self._claim_safely(index)
            if job is None:
                await self._wait_for_wakeup()
                continue
            await self._execute_safely(job, index)

    async def _claim_safely(self, index: int) -> IngestJob | None:
        try:
            return await self._claim()
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("ingest worker %s failed to claim a job", index)
            return None

    async def _wait_for_wakeup(self) -> None:
        try:
            await asyncio.wait_for(self._wakeup.wait(), timeout=self._poll_interval)
        except (asyncio.TimeoutError, TimeoutError):
            pass
        self._wakeup.clear()

    async def _execute_safely(self, job: IngestJob, index: int) -> None:
        try:
            await self._execute(job)
        except asyncio.CancelledError:
            raise
        except ClaimLost:
            logger.error(
                "ingest worker %s: job %s lost its claim; stopping this attempt",
                index,
                job.id,
            )
        except Exception as exc:  # _execute should never raise; log and keep going
            logger.exception("ingest worker %s crashed on job %s", index, job.id)
            # A job that raised outside the handler would otherwise stay
            # ``running`` with a renewing lease forever; fail it explicitly.
            try:
                await self._fail(
                    job, f"{type(exc).__name__}: {exc}", retryable=False
                )
            except ClaimLost:
                logger.error(
                    "ingest worker %s: job %s lost its claim while failing",
                    index,
                    job.id,
                )
            except Exception:
                logger.exception("could not fail crashed job %s", job.id)

    async def _claim(self) -> IngestJob | None:
        """Atomically claim one pending job and its graph lease, or return ``None``.

        A cheap read guards the write transaction: idle workers otherwise open a
        ``BEGIN IMMEDIATE`` transaction every poll interval just to discover
        there is nothing to do, which on some filesystems costs tens of
        milliseconds of write-lock time and starves ``mutation_slot``.
        """
        conn = self._conn
        if conn is None:
            return None
        now = now_iso()
        async with self._db_lock:
            cursor = await conn.execute(
                PENDING_EXISTS_SQL, (STATUS_PENDING, now, STATUS_RUNNING, now, self._owner_id)
            )
            has_pending = await cursor.fetchone() is not None
            await cursor.close()
        if not has_pending:
            return None
        now = now_iso()
        async with self._db_lock:
            try:
                claim, exhausted = await self._claim_row_unlocked(conn, now)
            except ClaimLost:
                return None
            except sqlite3.OperationalError as exc:
                if is_busy_error(exc):
                    # Busy database: the worker retries on the next poll.
                    return None
                logger.exception("ingest claim failed")
                raise
            if claim is not None:
                # Register while the database lock is still held: a sibling
                # worker must not see a just-claimed job as orphaned.
                self._active_claims[claim.id] = (claim.claim_token, claim.graph_id)
        for job in exhausted:
            self._notify_job_episodes(job, failure=ATTEMPTS_EXHAUSTED_ERROR)
            await self._fail_batch_item(job, ATTEMPTS_EXHAUSTED_ERROR)
        if claim is None:
            return None
        self._in_flight += 1
        self._idle.clear()
        return claim

    async def _claim_row_unlocked(
        self, conn: aiosqlite.Connection, now: str
    ) -> tuple[IngestJob | None, list[IngestJob]]:
        """Fence a claim or terminalize exhausted jobs in one transaction."""
        async with transaction(conn):
            # Only truly expired leases may be reclaimed. Jobs of this process
            # are excluded: if our own heartbeat is late, the worker is still
            # executing and must not have its lease stolen from under it.
            await self._park_running_expired_unlocked(
                conn, now, exclude_owner=self._owner_id
            )
            # A running job owned by this process but absent from _active_claims
            # has no worker anymore (abandoned handler). It would otherwise stay
            # running forever because the owner-excluding park above skips it.
            await self._park_orphaned_own_jobs_unlocked(conn)
            exhausted = await self._fail_exhausted_jobs_unlocked(conn, now)
            if exhausted:
                return None, exhausted
            if await self._mutation_held_unlocked(conn, now):
                return None, []
            # Global job budget: count live leases in the shared database so
            # multiple processes do not each run the configured concurrency.
            if await self._live_running_count_unlocked(conn, now) >= self._concurrency:
                return None, []
            chosen = await self._select_claimable_unlocked(conn, now)
            if chosen is None:
                return None, []
            job_id = int(chosen["id"])
            claim_token = self._new_claim_token(job_id)
            if not await self._take_claim_unlocked(
                conn,
                chosen,
                job_id=job_id,
                claim_token=claim_token,
                now=now,
            ):
                raise ClaimLost(f"job {job_id} was claimed by another process")
            # Progress is keyed by job id. Re-enqueueing a placeholder re-points
            # its row at the new job (without resetting done/cancelled), so this
            # lookup sees progress from an earlier attempt as well.
            completed, results, cancelled = await self._episode_progress_unlocked(
                conn, job_id
            )
        claim = self._build_job(
            job_id=job_id,
            chosen=chosen,
            claim_token=claim_token,
            completed=completed,
            results=results,
            cancelled=cancelled,
        )
        return claim, []

    async def _fail_exhausted_jobs_unlocked(
        self, conn: aiosqlite.Connection, now: str
    ) -> list[IngestJob]:
        """Fail exhausted pending jobs and capture their progress for notifications."""
        async with conn.execute(
            "UPDATE ingest_jobs SET status = ?, last_error = ?, finished_at = ?, "
            "not_before = NULL WHERE status = ? AND attempts >= max_attempts "
            "RETURNING id, graph_id, kind, payload, attempts, max_attempts, episode_uuids",
            (STATUS_FAILED, ATTEMPTS_EXHAUSTED_ERROR, now, STATUS_PENDING),
        ) as cursor:
            rows = await cursor.fetchall()
        jobs = []
        for row in rows:
            completed, _, cancelled = await self._episode_progress_unlocked(conn, row["id"])
            jobs.append(
                IngestJob(
                    id=row["id"],
                    graph_id=row["graph_id"],
                    kind=row["kind"],
                    payload=json.loads(row["payload"]),
                    attempts=row["attempts"],
                    max_attempts=row["max_attempts"],
                    claim_token="",
                    episode_uuids=json.loads(row["episode_uuids"]),
                    completed_episode_uuids=completed,
                    cancelled_episode_uuids=cancelled,
                )
            )
        return jobs

    async def _select_claimable_unlocked(
        self, conn: aiosqlite.Connection, now: str
    ) -> aiosqlite.Row | None:
        """Return the oldest claimable job row, or ``None``.

        Graphs this process is still executing are excluded even if their lease
        has expired: a stalled heartbeat must not let the same process claim a
        second job for a graph the old worker is still writing.
        """
        sql = CLAIM_SELECT_SQL
        params: list[Any] = [
            STATUS_PENDING, now, now, STATUS_RUNNING, now, STATUS_PENDING, STATUS_RUNNING,
        ]
        active_graphs = tuple(
            {graph_id for _token, graph_id in self._active_claims.values()}
        )
        if active_graphs:
            placeholders = ", ".join("?" for _ in active_graphs)
            sql += f" AND j.graph_id NOT IN ({placeholders})"
            params.extend(active_graphs)
        sql += " ORDER BY j.id LIMIT ?"
        params.append(CLAIM_BATCH_LIMIT)
        cursor = await conn.execute(sql, tuple(params))
        chosen = await cursor.fetchone()
        await cursor.close()
        return chosen

    async def _take_claim_unlocked(
        self,
        conn: aiosqlite.Connection,
        chosen: aiosqlite.Row,
        *,
        job_id: int,
        claim_token: str,
        now: str,
    ) -> bool:
        """Take the graph lease and fence the job; ``False`` when it was lost."""
        # Selecting only unleased graphs means this upsert never steals a
        # live lease; an expired row is simply taken over.
        await conn.execute(
            "INSERT INTO graph_leases (graph_id, owner, claim_token, expires_at) "
            "VALUES (?, ?, ?, ?) "
            "ON CONFLICT(graph_id) DO UPDATE SET owner = excluded.owner, "
            "claim_token = excluded.claim_token, expires_at = excluded.expires_at",
            (
                chosen["graph_id"],
                self._owner_id,
                claim_token,
                _iso_after(GRAPH_LEASE_SECONDS),
            ),
        )
        cursor = await conn.execute(
            "UPDATE ingest_jobs SET status = ?, attempts = attempts + 1, "
            "started_at = ?, claimed_by = ?, claim_token = ?, lease_expires_at = ? "
            "WHERE id = ? AND status = ?",
            (
                STATUS_RUNNING,
                now,
                self._owner_id,
                claim_token,
                _iso_after(JOB_LEASE_SECONDS),
                job_id,
                STATUS_PENDING,
            ),
        )
        won = cursor.rowcount == 1
        await cursor.close()
        return won

    def _new_claim_token(self, job_id: int) -> str:
        """Return a unique fencing token for one claim attempt."""
        return f"{self._owner_id}:{job_id}:{uuid_lib.uuid4().hex}"

    def _build_job(
        self,
        *,
        job_id: int,
        chosen: aiosqlite.Row,
        claim_token: str,
        completed: set[str],
        results: dict[str, str],
        cancelled: set[str],
    ) -> IngestJob:
        async def persist_done(episode_uuid: str, result_uuid: str | None) -> None:
            await self._persist_episode_done(
                job_id=job_id,
                claim_token=claim_token,
                episode_uuid=episode_uuid,
                result_uuid=result_uuid,
            )

        async def ensure_claim() -> None:
            await self._assert_claim(job_id, claim_token)

        return IngestJob(
            id=job_id,
            graph_id=chosen["graph_id"],
            kind=chosen["kind"],
            payload=json.loads(chosen["payload"] or "{}"),
            attempts=int(chosen["attempts"]) + 1,
            max_attempts=int(chosen["max_attempts"]),
            claim_token=claim_token,
            episode_uuids=list(json.loads(chosen["episode_uuids"] or "[]")),
            completed_episode_uuids=completed,
            completed_episode_results=results,
            cancelled_episode_uuids=cancelled,
            retryable_predicate=self._retryable,
            persist_episode_done=persist_done,
            claim_checker=ensure_claim,
        )

    async def _mutation_held_unlocked(
        self, conn: aiosqlite.Connection, now: str
    ) -> bool:
        """Whether another process holds the mutation lock (uses ``conn``)."""
        cursor = await conn.execute(
            "SELECT owner, expires_at FROM ingest_locks WHERE name = ?",
            (MUTATION_LOCK_NAME,),
        )
        row = await cursor.fetchone()
        await cursor.close()
        if row is None:
            return False
        if row["expires_at"] > now:
            return True
        await conn.execute(
            "DELETE FROM ingest_locks WHERE name = ? AND expires_at <= ?",
            (MUTATION_LOCK_NAME, now),
        )
        return False

    async def _assert_claim(self, job_id: int, claim_token: str) -> None:
        """Raise :class:`ClaimLost` unless ``(job_id, claim_token)`` still runs."""
        conn = self._conn
        if conn is None:
            raise ClaimLost(f"job {job_id} lost its claim: queue stopped")
        async with self._db_lock:
            cursor = await conn.execute(
                "SELECT 1 FROM ingest_jobs WHERE id = ? AND claim_token = ? "
                "AND status = ?",
                (job_id, claim_token, STATUS_RUNNING),
            )
            row = await cursor.fetchone()
            await cursor.close()
        if row is None:
            raise ClaimLost(f"job {job_id} no longer owns claim {claim_token}")

    async def _episode_progress_unlocked(
        self, conn: aiosqlite.Connection, job_id: int
    ) -> tuple[set[str], dict[str, str], set[str]]:
        """Load this job's episode progress without binding one param per uuid.

        A ``/graph-batch`` job may carry tens of thousands of placeholder uuids;
        an ``IN (?, ?, ...)`` over all of them exceeds SQLite's variable limit
        and used to be swallowed as a claim failure, leaving the job pending
        forever. Rows are keyed by job id instead.
        """
        cursor = await conn.execute(
            "SELECT episode_uuid, done, cancelled, result_uuid "
            "FROM ingest_job_episodes WHERE job_id = ?",
            (job_id,),
        )
        rows = await cursor.fetchall()
        await cursor.close()
        completed = {row["episode_uuid"] for row in rows if row["done"]}
        results = {
            row["episode_uuid"]: row["result_uuid"]
            for row in rows
            if row["done"] and row["result_uuid"]
        }
        cancelled = {row["episode_uuid"] for row in rows if row["cancelled"]}
        return completed, results, cancelled

    async def _persist_episode_done(
        self,
        *,
        job_id: int,
        claim_token: str,
        episode_uuid: str,
        result_uuid: str | None,
    ) -> None:
        """Record one written episode, distinguishing a lost claim from a missing row.

        A missing progress row is repaired in place; only a claim that no longer
        owns the job raises :class:`ClaimLost`. Treating "row deleted" as a lost
        lease used to abandon the job, which then stayed ``running`` forever.
        """
        conn = self._conn
        if conn is None:
            raise ClaimLost(f"job {job_id} lost its claim: queue stopped")
        async with self._db_lock:
            async with transaction(conn):
                cursor = await conn.execute(
                    "SELECT graph_id FROM ingest_jobs WHERE id = ? AND claim_token = ? "
                    "AND status = ?",
                    (job_id, claim_token, STATUS_RUNNING),
                )
                job_row = await cursor.fetchone()
                await cursor.close()
                if job_row is None:
                    raise ClaimLost(
                        f"episode {episode_uuid} progress for job {job_id} was not "
                        "persisted: claim lost"
                    )
                # Recreate the row when it is missing (retention cleanup, an old
                # database, or a re-enqueued placeholder). Existing done /
                # cancelled state is preserved; only ownership moves forward.
                await conn.execute(
                    "INSERT INTO ingest_job_episodes "
                    "(episode_uuid, job_id, graph_id, done, cancelled, result_uuid, created_at) "
                    "VALUES (?, ?, ?, 0, 0, NULL, ?) "
                    "ON CONFLICT(episode_uuid) DO UPDATE SET "
                    "job_id = excluded.job_id, graph_id = excluded.graph_id",
                    (episode_uuid, job_id, job_row["graph_id"], now_iso()),
                )
                await conn.execute(
                    "UPDATE ingest_job_episodes SET done = 1, "
                    "result_uuid = COALESCE(?, result_uuid) "
                    "WHERE episode_uuid = ? AND cancelled = 0",
                    (result_uuid, episode_uuid),
                )

    async def _execute(self, job: IngestJob) -> None:
        try:
            succeeded, result_uuid = await self._invoke_handler(job)
            if not succeeded:
                return
            try:
                await self._finish(job, result_uuid)
            except ClaimLost:
                logger.error(
                    "ingest job %s (%s, %s) finished after losing its claim; "
                    "discarding this attempt's result",
                    job.id,
                    job.kind,
                    job.graph_id,
                )
        finally:
            self._active_claims.pop(job.id, None)
            try:
                await self._release_graph_lease(job)
            except Exception:  # lease cleanup must never masquerade as job failure
                logger.exception("could not release graph lease for %s", job.graph_id)
            finally:
                self._release_slot()

    async def _invoke_handler(self, job: IngestJob) -> tuple[bool, str | None]:
        """Run the handler once, recording any failure; ``(False, None)`` if so."""
        from engine.ingest_tasks import HANDLERS  # local import breaks the cycle

        handler = HANDLERS.get(job.kind)
        if handler is None:
            await self._record_failure(
                job, f"unknown ingest job kind: {job.kind}", retryable=False
            )
            return False, None
        try:
            # A hung upstream must not hold the job (and the mutation drain)
            # forever; the timeout is retryable so the queue backs off.
            result_uuid = await asyncio.wait_for(
                handler(self._graphiti, job),
                timeout=self._job_timeout_seconds,
            )
        except ClaimLost:
            logger.error(
                "ingest job %s (%s, %s) lost its claim; stopping this attempt",
                job.id,
                job.kind,
                job.graph_id,
            )
            return False, None
        except asyncio.TimeoutError as exc:
            await self._record_failure(
                job,
                f"TimeoutError: job exceeded {self._job_timeout_seconds:.0f}s",
                retryable=job.will_retry(exc),
            )
            return False, None
        except Exception as exc:
            await self._record_failure(
                job, f"{type(exc).__name__}: {exc}", retryable=job.will_retry(exc)
            )
            return False, None
        return True, result_uuid

    async def _record_failure(
        self, job: IngestJob, error: str, *, retryable: bool
    ) -> None:
        """Record a handler failure, ignoring a claim that was already lost."""
        try:
            await self._fail(job, error, retryable=retryable)
        except ClaimLost:
            logger.error(
                "ingest job %s (%s, %s) lost its claim before the failure "
                "could be recorded",
                job.id,
                job.kind,
                job.graph_id,
            )

    def _release_slot(self) -> None:
        self._in_flight = max(0, self._in_flight - 1)
        if self._in_flight == 0:
            self._idle.set()

    async def _release_graph_lease(self, job: IngestJob) -> None:
        """Release only the lease this exact claim owns.

        Deleting by ``(graph_id, owner)`` alone let a stale job remove the lease
        of a newer job belonging to the same process, which would allow a third
        process to claim the graph concurrently.
        """
        conn = self._conn
        if conn is None:
            return
        async with self._db_lock:
            await conn.execute(
                "DELETE FROM graph_leases "
                "WHERE graph_id = ? AND owner = ? AND claim_token = ?",
                (job.graph_id, self._owner_id, job.claim_token),
            )

    async def _finish(self, job: IngestJob, result_uuid: str | None) -> None:
        updated = await self._update_claimed(
            job,
            "UPDATE ingest_jobs SET status = ?, finished_at = ?, last_error = NULL, "
            "result_uuid = ?, claimed_by = NULL, claim_token = NULL, "
            "lease_expires_at = NULL WHERE id = ? AND claim_token = ?",
            (STATUS_DONE, now_iso(), result_uuid),
        )
        if updated == 0:
            raise ClaimLost(f"job {job.id} finished after losing its claim")
        self._notify_job_episodes(job)
        logger.info("ingest job %s done (%s, %s)", job.id, job.kind, job.graph_id)
        await self._cleanup_finished_safely()

    async def _fail(self, job: IngestJob, error: str, *, retryable: bool) -> None:
        if retryable:
            await self._schedule_retry(job, error)
        else:
            await self._fail_permanently(job, error)

    async def _schedule_retry(self, job: IngestJob, error: str) -> None:
        """Park a failed attempt back to pending with linear backoff."""
        delay = self._retry_backoff_seconds * max(1, job.attempts)
        retry_at = datetime.now(timezone.utc) + timedelta(seconds=delay)
        logger.warning(
            "ingest job %s (%s, %s) failed on attempt %s/%s, retrying in %.0fs: %s",
            job.id,
            job.kind,
            job.graph_id,
            job.attempts,
            job.max_attempts,
            delay,
            error,
        )
        updated = await self._update_claimed(
            job,
            "UPDATE ingest_jobs SET status = ?, started_at = NULL, last_error = ?, "
            "not_before = ?, claimed_by = NULL, claim_token = NULL, "
            "lease_expires_at = NULL WHERE id = ? AND claim_token = ?",
            (STATUS_PENDING, error, retry_at.isoformat()),
        )
        if updated == 0:
            raise ClaimLost(f"job {job.id} lost its claim while scheduling a retry")
        self._wakeup.set()

    async def _fail_permanently(self, job: IngestJob, error: str) -> None:
        """Mark a job failed and notify every episode's terminal outcome."""
        logger.error(
            "ingest job %s (%s, %s) failed permanently: %s",
            job.id,
            job.kind,
            job.graph_id,
            error,
        )
        updated = await self._update_claimed(
            job,
            "UPDATE ingest_jobs SET status = ?, finished_at = ?, last_error = ?, "
            "claimed_by = NULL, claim_token = NULL, lease_expires_at = NULL "
            "WHERE id = ? AND claim_token = ?",
            (STATUS_FAILED, now_iso(), error),
        )
        if updated == 0:
            raise ClaimLost(f"job {job.id} failed after losing its claim")
        self._notify_job_episodes(job, failure=error)
        # A permanently failed ``batch_item`` job would otherwise leave its item
        # (and the whole batch) ``processing`` forever: the handler's own failure
        # path is skipped by cancellation/timeout, so the queue terminalises it
        # here. The update is conditional, so a succeeded item is never demoted.
        await self._fail_batch_item(job, error)
        await self._cleanup_finished_safely()

    def _notify_job_episodes(
        self, job: IngestJob, *, failure: str | None = None
    ) -> None:
        """Report every episode's terminal outcome exactly once.

        Without ``failure`` the job completed: cancelled episodes stay
        cancelled and the rest are done. With ``failure``, written episodes are
        still reported done and only the missing ones carry the error. The
        in-memory sets are authoritative for this attempt: the claim loaded the
        same progress from SQLite and every write updates both.
        """
        completed = job.completed_episode_uuids
        for episode_uuid in job.episode_uuids:
            if episode_uuid in job.cancelled_episode_uuids:
                notify_episode(episode_uuid, EpisodeOutcome(STATUS_CANCELLED))
            elif failure is not None and episode_uuid not in completed:
                notify_episode(
                    episode_uuid, EpisodeOutcome(STATUS_FAILED, failure)
                )
            else:
                notify_episode(episode_uuid, EpisodeOutcome(STATUS_DONE))

    async def _fail_batch_item(self, job: IngestJob, error: str) -> None:
        """Terminalise the durable batch item of a permanently failed job."""
        if job.kind != "batch_item":
            return
        batch_id = job.payload.get("batch_id")
        item_id = job.payload.get("item_id")
        if not batch_id or not item_id:
            return
        from engine import zep_batches  # local import avoids a module cycle

        try:
            await zep_batches.mark_item_failed(batch_id, item_id, error)
        except Exception:
            # Never mask the job failure behind a state-update failure; startup
            # recovery repairs a batch item that is still ``processing``.
            logger.exception(
                "could not mark batch item %s of batch %s failed",
                item_id,
                batch_id,
            )

    async def _update_claimed(
        self, job: IngestJob, sql: str, params: tuple[Any, ...]
    ) -> int:
        """Run an ownership-fenced update and return its rowcount."""
        conn = self._conn
        if conn is None:
            return 0
        async with self._db_lock:
            cursor = await conn.execute(sql, (*params, job.id, job.claim_token))
            rowcount = cursor.rowcount or 0
            await cursor.close()
            await conn.commit()
        return rowcount

    async def _cleanup_finished_safely(self, *, force: bool = False) -> None:
        """Run retention cleanup without turning a finished job into a failure."""
        try:
            await self._cleanup_finished(force=force)
        except Exception:
            logger.exception("ingest queue retention cleanup failed")

    async def _cleanup_finished(self, *, force: bool = False) -> None:
        """Prune finished jobs, their episode index, and stale leases."""
        conn = self._conn
        if conn is None:
            return
        loop = asyncio.get_running_loop()
        if not force:
            self._finished_since_cleanup += 1
            if self._finished_since_cleanup < CLEANUP_EVERY:
                return
        self._finished_since_cleanup = 0
        self._last_cleanup = loop.time()
        now_dt = datetime.now(timezone.utc)
        now = now_iso()
        done_cutoff = (now_dt - timedelta(seconds=KEEP_FINISHED_JOB_SECONDS)).isoformat()
        failed_cutoff = (now_dt - timedelta(seconds=KEEP_FAILED_JOB_SECONDS)).isoformat()
        alias_cutoff = (now_dt - timedelta(seconds=KEEP_EPISODE_ALIAS_SECONDS)).isoformat()
        async with self._db_lock:
            async with transaction(conn):
                await self._delete_jobs_unlocked(
                    conn, (STATUS_DONE, STATUS_CANCELLED), done_cutoff
                )
                await self._delete_jobs_unlocked(conn, (STATUS_FAILED,), failed_cutoff)
                await self._cap_failed_jobs_unlocked(conn)
                await self._prune_episode_aliases_unlocked(conn, alias_cutoff)
                await conn.execute("DELETE FROM graph_leases WHERE expires_at <= ?", (now,))
                await conn.execute("DELETE FROM ingest_locks WHERE expires_at <= ?", (now,))

    async def _cap_failed_jobs_unlocked(self, conn: aiosqlite.Connection) -> None:
        """Cap the failure history even when it is younger than its retention."""
        await conn.execute(
            "DELETE FROM ingest_job_episodes WHERE done = 0 AND cancelled = 0 AND job_id IN ("
            "SELECT id FROM ingest_jobs WHERE status = ? "
            "ORDER BY id DESC LIMIT -1 OFFSET ?)",
            (STATUS_FAILED, MAX_FAILED_JOBS),
        )
        await conn.execute(
            "DELETE FROM ingest_jobs WHERE id IN ("
            "SELECT id FROM ingest_jobs WHERE status = ? "
            "ORDER BY id DESC LIMIT -1 OFFSET ?)",
            (STATUS_FAILED, MAX_FAILED_JOBS),
        )

    async def _prune_episode_aliases_unlocked(
        self, conn: aiosqlite.Connection, alias_cutoff: str
    ) -> None:
        """Keep terminal placeholder mappings longer than their jobs."""
        await conn.execute(
            "DELETE FROM ingest_job_episodes "
            "WHERE created_at < ? AND (done = 1 OR cancelled = 1) "
            "AND job_id NOT IN (SELECT id FROM ingest_jobs WHERE status IN (?, ?))",
            (alias_cutoff, STATUS_PENDING, STATUS_RUNNING),
        )
        await conn.execute(
            "DELETE FROM ingest_job_episodes "
            "WHERE created_at < ? AND done = 0 AND cancelled = 0 "
            "AND job_id NOT IN (SELECT id FROM ingest_jobs)",
            (alias_cutoff,),
        )

    async def _delete_jobs_unlocked(
        self,
        conn: aiosqlite.Connection,
        statuses: tuple[str, ...],
        cutoff: str,
    ) -> None:
        placeholders = ", ".join("?" for _ in statuses)
        # Episode mappings are pruned separately by their own retention window.
        await conn.execute(
            f"DELETE FROM ingest_jobs WHERE status IN ({placeholders}) AND finished_at < ?",
            (*statuses, cutoff),
        )

    # ── mutation lock internals ──────────────────────────────────────────────

    async def _acquire_mutation_lock(self, token: str, deadline: float) -> None:
        loop = asyncio.get_running_loop()
        while not await self._try_acquire_mutation_lock(token):
            if loop.time() >= deadline:
                raise MutationTimeoutError(
                    "Timed out waiting for the mutation lock; another destructive "
                    "operation is still running"
                )
            await asyncio.sleep(MUTATION_POLL_INTERVAL_SECONDS)

    async def _try_acquire_mutation_lock(self, token: str) -> bool:
        conn = self._conn
        if conn is None:
            return True
        try:
            async with self._db_lock:
                return await self._try_acquire_mutation_unlocked(conn, token, now_iso())
        except sqlite3.OperationalError:
            return False

    async def _try_acquire_mutation_unlocked(
        self, conn: aiosqlite.Connection, token: str, now: str
    ) -> bool:
        """Take the mutation lock unless a live different owner holds it."""
        async with transaction(conn):
            cursor = await conn.execute(
                "SELECT owner, expires_at FROM ingest_locks WHERE name = ?",
                (MUTATION_LOCK_NAME,),
            )
            row = await cursor.fetchone()
            await cursor.close()
            if row is not None and row["expires_at"] > now and row["owner"] != token:
                return False
            await conn.execute(
                "INSERT INTO ingest_locks (name, owner, expires_at) VALUES (?, ?, ?) "
                "ON CONFLICT(name) DO UPDATE SET owner = excluded.owner, "
                "expires_at = excluded.expires_at",
                (MUTATION_LOCK_NAME, token, _iso_after(MUTATION_LEASE_SECONDS)),
            )
            return True

    async def _release_mutation_lock(self, token: str) -> None:
        conn = self._conn
        if conn is not None:
            async with self._db_lock:
                await conn.execute(
                    "DELETE FROM ingest_locks WHERE name = ? AND owner = ?",
                    (MUTATION_LOCK_NAME, token),
                )
        self._wakeup.set()

    async def _wait_for_ingest_drain(self, deadline: float, *, token: str) -> None:
        """Wait until nothing is writing, or fail after ``deadline``."""
        loop = asyncio.get_running_loop()
        while True:
            running = await self._running_job_count()
            live_leases = await self._live_graph_lease_count()
            if self._mutation_token != token or not await self._holds_mutation_lock(token):
                raise MutationTimeoutError(MUTATION_LOCK_LOST_ERROR)
            if running == 0 and live_leases == 0 and self._in_flight == 0:
                return
            if loop.time() >= deadline:
                raise MutationTimeoutError(
                    "Timed out waiting for in-flight ingest writes to drain "
                    f"({running} running, {live_leases} live graph leases, "
                    f"{self._in_flight} in-flight here)"
                )
            await asyncio.sleep(MUTATION_POLL_INTERVAL_SECONDS)

    async def _running_job_count(self) -> int:
        """Count running jobs after parking any whose owner lease expired."""
        conn = self._conn
        if conn is None:
            return 0
        async with self._db_lock:
            count = await self._count_running_unlocked(conn)
            if count == 0:
                return 0
            # Only pay for the write transaction when there is something that
            # might need parking.
            now = now_iso()
            try:
                async with transaction(conn):
                    await self._park_running_expired_unlocked(
                        conn, now, exclude_owner=self._owner_id
                    )
                    # An abandoned handler in this process must not keep the
                    # drain waiting on a job no worker will ever finish.
                    await self._park_orphaned_own_jobs_unlocked(conn)
                    count = await self._count_running_unlocked(conn)
            except sqlite3.OperationalError:
                return 1  # busy: retry on the next drain poll
        return count

    async def _count_running_unlocked(self, conn: aiosqlite.Connection) -> int:
        cursor = await conn.execute(
            "SELECT COUNT(*) AS c FROM ingest_jobs WHERE status = ?",
            (STATUS_RUNNING,),
        )
        row = await cursor.fetchone()
        await cursor.close()
        return int(row["c"] if row else 0)

    async def _live_graph_lease_count(self) -> int:
        """Count graph leases held by other processes that have not expired."""
        conn = self._conn
        if conn is None:
            return 0
        now = now_iso()
        async with self._db_lock:
            cursor = await conn.execute(
                "SELECT COUNT(*) AS c FROM graph_leases "
                "WHERE expires_at > ? AND owner != ?",
                (now, self._owner_id),
            )
            row = await cursor.fetchone()
            await cursor.close()
        return int(row["c"] if row else 0)


# ── module singleton ─────────────────────────────────────────────────────────

_queue: IngestQueue | None = None


def get_queue() -> IngestQueue:
    """Return the process-wide queue, raising if the lifespan never started it."""
    if _queue is None:
        raise RuntimeError(
            "Ingest queue is not running. Start it in the FastAPI lifespan before serving writes."
        )
    return _queue


async def start_queue(
    *,
    db_path: str,
    graphiti: Any,
    concurrency: int,
    poll_interval: float,
    max_pending: int,
    max_attempts: int,
    retry_backoff_seconds: float,
    retryable: Callable[[BaseException], bool] | None = None,
    job_timeout_seconds: float = DEFAULT_JOB_TIMEOUT_SECONDS,
    drain_timeout_seconds: float = DEFAULT_DRAIN_TIMEOUT_SECONDS,
) -> IngestQueue:
    """Start the process-wide queue (idempotent) and return it.

    The application passes every tuning value from :mod:`config` explicitly. The
    defaults on this signature (and on :class:`IngestQueue`) are convenience
    fallbacks for direct construction in tests; they intentionally mirror the
    values in ``config.Settings``.
    """
    global _queue
    if _queue is not None:
        return _queue
    queue = IngestQueue(
        db_path=db_path,
        graphiti=graphiti,
        concurrency=concurrency,
        poll_interval=poll_interval,
        max_pending=max_pending,
        max_attempts=max_attempts,
        retry_backoff_seconds=retry_backoff_seconds,
        retryable=retryable,
        job_timeout_seconds=job_timeout_seconds,
        drain_timeout_seconds=drain_timeout_seconds,
    )
    await queue.start()
    _queue = queue
    return queue


async def stop_queue(grace_seconds: float = DEFAULT_SHUTDOWN_GRACE_SECONDS) -> None:
    """Stop the process-wide queue, parking this process's unfinished jobs."""
    global _queue
    queue = _queue
    _queue = None
    if queue is not None:
        await queue.stop(grace_seconds=grace_seconds)


async def enqueue_job(
    *,
    kind: str,
    graph_id: str,
    payload: dict[str, Any],
    episode_uuids: list[str] | None = None,
) -> int:
    """Enqueue a job on the process-wide queue."""
    return await get_queue().enqueue(
        kind=kind,
        graph_id=graph_id,
        payload=payload,
        episode_uuids=episode_uuids,
    )


async def enqueue_jobs(jobs: list[EnqueueSpec]) -> list[int]:
    """Enqueue all jobs atomically on the process-wide queue."""
    return await get_queue().enqueue_many(jobs)


async def queue_stats() -> dict[str, int]:
    """Return queue depth per status, or zeros when the queue is stopped."""
    if _queue is None:
        return dict(EMPTY_STATS)
    return await _queue.stats()


@asynccontextmanager
async def mutation_slot(
    *, cancel_graph: str | None = None, forget_episodes: bool = False
):
    """Serialise destructive graph operations with the ingest workers.

    ``cancel_graph`` also cancels that graph's pending jobs, so a graph-level
    delete cannot be undone by work that was queued before it.
    """
    if _queue is None:
        yield
        return
    async with _queue.mutation_slot(
        cancel_graph=cancel_graph, forget_episodes=forget_episodes
    ):
        yield


async def lookup_episode_job(episode_uuid: str) -> EpisodeJobStatus | None:
    """Look up the job holding a placeholder episode uuid, if any."""
    if _queue is None:
        return None
    return await _queue.lookup_episode_job(episode_uuid)


async def cancel_episode_job(episode_uuid: str) -> dict[str, Any] | None:
    """Cancel the pending episode, if any, without cancelling its siblings."""
    if _queue is None:
        return None
    return await _queue.cancel_episode(episode_uuid)


async def forget_episode_job(episode_uuid: str) -> None:
    """Forget a placeholder episode after its real episode was deleted."""
    if _queue is None:
        return
    await _queue.forget_episode(episode_uuid)
