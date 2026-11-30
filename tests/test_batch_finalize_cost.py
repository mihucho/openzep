"""Regression tests for batch finalization on item transitions."""

from tempfile import TemporaryDirectory
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, patch

from engine import zep_batches


class TestBatchFinalizeCost(IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        """Open an isolated SQLite store for each test."""
        temp_dir = self.enterContext(TemporaryDirectory())
        await zep_batches.init_store(f"{temp_dir}/batches.db")
        self.addAsyncCleanup(zep_batches.close_store)

    async def _batch_item(self):
        batch = await zep_batches.create_batch()
        (item,) = await zep_batches.add_items(
            batch.batch_id, [{"type": "graph_episode", "data": "hello"}]
        )
        await zep_batches.mark_batch_processing(batch.batch_id)
        return batch.batch_id, item["item_id"]

    async def test_nonterminal_item_transitions_skip_finalize(self):
        batch_item = await self._batch_item()
        with patch.object(zep_batches, "_finalize_unlocked", new_callable=AsyncMock) as finalize:
            assert await zep_batches.mark_item_processing(*batch_item)
            assert await zep_batches.reset_item_to_queued(*batch_item)

        finalize.assert_not_awaited()

    async def test_terminal_item_transitions_finalize_batch(self):
        transitions = (
            (zep_batches.mark_item_succeeded, ("episode-1",), zep_batches.BATCH_SUCCEEDED),
            (zep_batches.mark_item_failed, ("failure",), zep_batches.BATCH_PARTIAL),
            (zep_batches.mark_item_cancelled, (), zep_batches.BATCH_PARTIAL),
        )
        for transition, args, expected in transitions:
            with self.subTest(transition=transition.__name__):
                batch_item = await self._batch_item()
                assert await zep_batches.mark_item_processing(*batch_item)
                assert await transition(*batch_item, *args)

                batch = await zep_batches.get_batch(batch_item[0])
                assert batch.status == expected

    async def test_processing_empty_batch_succeeds(self):
        from routers.batches import batch_process

        batch = await zep_batches.create_batch()
        result = await batch_process(batch.batch_id)

        assert result["status"] == zep_batches.BATCH_SUCCEEDED
        assert result["completed_at"] is not None
