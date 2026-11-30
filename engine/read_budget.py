import asyncio

from config import settings

# Each process has its own budget, so capacity multiplies with process count.
_read_loop: asyncio.AbstractEventLoop | None = None
_read_semaphore: asyncio.Semaphore | None = None


def read_budget() -> asyncio.Semaphore:
    """Return the async read context for the running event loop, creating it lazily."""
    global _read_loop, _read_semaphore
    loop = asyncio.get_running_loop()
    if _read_loop is not loop or _read_semaphore is None:
        _read_semaphore = asyncio.Semaphore(settings.graph_max_concurrent_reads)
        _read_loop = loop
    return _read_semaphore
