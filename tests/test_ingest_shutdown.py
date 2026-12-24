"""После остановки ingest старые задания не должны оставаться running."""
import asyncio
import unittest
from unittest.mock import AsyncMock

from ingest.main import SourceJobs
from ingest.sources.base import AbstractSource


class SlowSource(AbstractSource):
    def __init__(self):
        super().__init__("test", "design", {}, None, AsyncMock())
        self.started = asyncio.Event()
        self.release = asyncio.Event()
        self.runtime_store.start_run.return_value = "first"
        self.runtime_store.load_checkpoint.return_value = {}
        self.update_runtime_state = AsyncMock()

    async def fetch(self):
        self.started.set()
        await self.release.wait()
        return []


class IngestShutdownTest(unittest.IsolatedAsyncioTestCase):
    async def test_shutdown_waits_for_current_source_and_blocks_late_jobs(self):
        jobs = SourceJobs()
        source = SlowSource()
        task = asyncio.create_task(jobs.run(source))
        await asyncio.wait_for(source.started.wait(), timeout=2)
        drain = asyncio.create_task(jobs.stop(timeout=2))
        await asyncio.sleep(0)
        self.assertFalse(drain.done())
        late = AsyncMock()
        await jobs.run(late)
        late.run.assert_not_awaited()
        source.release.set()
        await drain
        self.assertTrue(task.done())
        source.runtime_store.finish_run.assert_awaited_once()
        self.assertEqual(source.runtime_store.finish_run.await_args.kwargs["status"], "success")

    async def test_expired_grace_marks_only_interrupted_run_and_keeps_checkpoint(self):
        jobs = SourceJobs()
        source = SlowSource()
        task = asyncio.create_task(jobs.run(source))
        await asyncio.wait_for(source.started.wait(), timeout=2)
        await jobs.stop(timeout=0)
        self.assertTrue(task.cancelled())
        source.runtime_store.finish_run.assert_awaited_once_with(
            "first", status="error", fetched_count=0, emitted_count=0,
            error_text="interrupted_by_ingest_shutdown",
        )
        source.update_runtime_state.assert_not_awaited()


if __name__ == "__main__":
    unittest.main()
