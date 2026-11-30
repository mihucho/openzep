"""Shared UTC timestamp helpers for the queue and batch state.

Both the ingestion queue and the SQLite batch store fence rows with ISO-8601
timestamps, so they must use the exact same representation to compare lexically.
"""

from __future__ import annotations

from datetime import datetime, timezone


def now_iso() -> str:
    """Return the current UTC time as an ISO-8601 string."""
    return datetime.now(timezone.utc).isoformat()
