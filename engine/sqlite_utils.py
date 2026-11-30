"""Shared SQLite helpers for the ingest queue and the batch store.

Both stores open WAL databases with ``isolation_level=None`` and need the same
behaviour: explicit ``BEGIN IMMEDIATE`` transactions and retries while another
process holds the write lock. Keeping one copy here makes the two modules agree
on timing and busy-error detection instead of drifting apart.
"""

from __future__ import annotations

import asyncio
import sqlite3
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

import aiosqlite

BUSY_TIMEOUT_MS = 5000
RETRY_ATTEMPTS = 10
RETRY_DELAY_SECONDS = 0.05
MAX_RETRY_DELAY_SECONDS = 1.0


def is_busy_error(exc: sqlite3.OperationalError) -> bool:
    """True when SQLite rejected a statement because the database is locked."""
    message = str(exc).lower()
    return "locked" in message or "busy" in message


@asynccontextmanager
async def transaction(
    conn: aiosqlite.Connection,
) -> AsyncIterator[aiosqlite.Connection]:
    """Run statements in one ``BEGIN IMMEDIATE`` transaction.

    The transaction is deliberately explicit (``isolation_level=None``): callers
    can see the begin/commit/rollback in their own code instead of relying on
    implicit sqlite3 state, which is hard to audit.
    """
    if conn.in_transaction:
        # A cancelled COMMIT can leave the connection mid-transaction; recover
        # instead of failing every later statement with "cannot start a
        # transaction within a transaction".
        await conn.execute("ROLLBACK")
    try:
        await conn.execute("BEGIN IMMEDIATE")
        yield conn
    except BaseException:
        try:
            await conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        raise
    else:
        await conn.execute("COMMIT")


async def execute_retrying(
    conn: aiosqlite.Connection,
    sql: str,
    params: tuple[Any, ...] = (),
    *,
    attempts: int = RETRY_ATTEMPTS,
) -> aiosqlite.Cursor:
    """Execute one statement, retrying transient ``database is locked`` errors."""
    delay = RETRY_DELAY_SECONDS
    for attempt in range(1, attempts + 1):
        try:
            return await conn.execute(sql, params)
        except sqlite3.OperationalError as exc:
            if not is_busy_error(exc) or attempt >= attempts:
                raise
            await asyncio.sleep(delay)
            delay = min(delay * 2, MAX_RETRY_DELAY_SECONDS)
    raise AssertionError("unreachable")


async def set_wal(conn: aiosqlite.Connection) -> None:
    """Enable WAL, retrying while other processes hold the database."""
    await execute_retrying(conn, "PRAGMA journal_mode=WAL")


async def add_missing_columns(
    conn: aiosqlite.Connection,
    table: str,
    columns: dict[str, str],
    *,
    attempts: int = RETRY_ATTEMPTS,
) -> None:
    """Add columns introduced after the first release to an existing table.

    Runs under ``BEGIN IMMEDIATE`` so two processes starting at the same time
    cannot both run the same ALTER. A duplicate column error (from a legacy
    process that did not take the write lock) is ignored instead of aborting
    startup, and a busy write lock is retried.
    """
    delay = RETRY_DELAY_SECONDS
    for attempt in range(1, attempts + 1):
        try:
            async with transaction(conn):
                await _apply_missing_columns(conn, table, columns)
            return
        except sqlite3.OperationalError as exc:
            if not is_busy_error(exc) or attempt >= attempts:
                raise
            await asyncio.sleep(delay)
            delay = min(delay * 2, MAX_RETRY_DELAY_SECONDS)


async def _apply_missing_columns(
    conn: aiosqlite.Connection, table: str, columns: dict[str, str]
) -> None:
    """Add every column of ``columns`` that the table does not have yet."""
    cursor = await conn.execute(f"PRAGMA table_info({table})")
    existing = {row["name"] for row in await cursor.fetchall()}
    await cursor.close()
    for name, definition in columns.items():
        if name in existing:
            continue
        try:
            await conn.execute(f"ALTER TABLE {table} ADD COLUMN {name} {definition}")
        except sqlite3.OperationalError as exc:
            if "duplicate column name" not in str(exc).lower():
                raise
