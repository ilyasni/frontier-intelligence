"""Отдельно проверяем время в очереди и время после выдачи consumer."""
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from shared import redis_streams
from mcp.tools import display_dashboard


@pytest.mark.parametrize("idle_ms", [7560, 2450000])
async def test_last_delivery_is_independent_from_message_timestamp(monkeypatch, idle_ms):
    async def no_keys(**kwargs):
        for key in ():
            yield key

    client = SimpleNamespace(
        xinfo_groups=AsyncMock(return_value=[{
            "name": "enrichment_workers", "pending": 2, "lag": 0, "last-delivered-id": "2-0",
        }]),
        xpending_range=AsyncMock(return_value=[
            {"message_id": "1-0", "time_since_delivered": 1000},
            {"message_id": "2-0", "time_since_delivered": idle_ms},
        ]),
        xinfo_consumers=AsyncMock(return_value=[{"name": "worker", "idle": 1000}]),
        scan_iter=no_keys, aclose=AsyncMock(),
    )
    monkeypatch.setattr(redis_streams.aioredis, "from_url", lambda *a, **k: client)
    snapshot = await redis_streams.collect_redis_stream_snapshot(
        "redis://example", stream_groups=(redis_streams.DEFAULT_STREAM_GROUPS[0],), dlq_streams=(),
    )
    item = snapshot["streams"][0]
    assert item["oldest_pending_age_seconds"] > 3600
    assert item["max_pending_idle_seconds"] == idle_ms / 1000
    display = await display_dashboard.read_enrichment_queue("redis://example")
    expected = "delayed" if idle_ms > 300000 else "working"
    assert display_dashboard.pipeline_snapshot(display["streams"])["state"] == expected
