"""The Tab5 summary must use persisted detection and completion times."""

from datetime import UTC, datetime

import pytest
from pydantic import ValidationError


@pytest.mark.unit
def test_calendar_window_starts_two_weeks_before_moscow_monday():
    from mcp.tools.display_dashboard import calendar_bounds

    start, end = calendar_bounds(datetime(2026, 10, 21, 12, tzinfo=UTC))
    assert start == datetime(2026, 10, 4, 21, tzinfo=UTC)
    assert end == datetime(2026, 11, 1, 21, tzinfo=UTC)


@pytest.mark.unit
def test_calendar_days_merge_sources_and_exclude_future():
    from mcp.tools.display_dashboard import calendar_days

    now = datetime(2026, 10, 21, 12, tzinfo=UTC)
    rows = [
        {"day": "20261020"},  # trend
        {"day": "20261020"},  # emerging
        {"day": "20261021"},
        {"day": "20261022"},  # future calendar day
    ]
    assert calendar_days(rows, now) == ["20261020", "20261021"]


@pytest.mark.unit
def test_pipeline_state_requires_real_enrichment_group():
    from mcp.tools.display_dashboard import pipeline_snapshot

    assert pipeline_snapshot([]) == {"waiting": None, "in_progress": None, "state": "unavailable"}
    assert pipeline_snapshot(
        [
            {
                "stream": "stream:posts:parsed",
                "group": "enrichment_workers",
                "lag": 7,
                "pending": 2,
                "last_delivered_id": "123-0",
                "oldest_pending_age_seconds": 4,
                "consumers": [{"idle_seconds": 3}],
            }
        ]
    ) == {"waiting": 7, "in_progress": 2, "state": "working"}
    assert (
        pipeline_snapshot(
            [
                {
                    "stream": "stream:posts:parsed",
                    "group": "enrichment_workers",
                    "lag": 0,
                    "pending": 1,
                    "last_delivered_id": "123-0",
                    "oldest_pending_age_seconds": 301,
                }
            ]
        )["state"]
        == "delayed"
    )
    assert pipeline_snapshot(
        [
            {
                "stream": "stream:posts:parsed",
                "group": "enrichment_workers",
                "lag": None,
                "pending": 2,
                "last_delivered_id": "123-0",
                "consumers": [{"idle_seconds": 1}],
            }
        ]
    ) == {"waiting": None, "in_progress": 2, "state": "unavailable"}
    assert (
        pipeline_snapshot(
            [
                {
                    "stream": "stream:posts:parsed",
                    "group": "enrichment_workers",
                    "lag": 0,
                    "pending": 0,
                    "last_delivered_id": "123-0",
                    "consumers": [],
                }
            ]
        )["state"]
        == "unavailable"
    )
    assert pipeline_snapshot(
        [
            {
                "stream": "stream:posts:parsed",
                "group": "enrichment_workers",
                "lag": 5,
                "pending": 1,
                "last_delivered_id": "123-0",
                "diagnostics_ok": False,
            }
        ]
    ) == {"waiting": 5, "in_progress": 1, "state": "unavailable"}
    assert (
        pipeline_snapshot(
            [
                {
                    "stream": "stream:posts:parsed",
                    "group": "enrichment_workers",
                    "lag": 4,
                    "pending": 0,
                    "last_delivered_id": "123-0",
                    "consumers": [],
                }
            ]
        )["state"]
        == "delayed"
    )
    assert (
        pipeline_snapshot(
            [
                {
                    "stream": "stream:posts:parsed",
                    "group": "enrichment_workers",
                    "lag": 4,
                    "pending": 0,
                    "last_delivered_id": "123-0",
                    "consumers": [{"idle_seconds": 301}],
                }
            ]
        )["state"]
        == "delayed"
    )


@pytest.mark.unit
def test_processed_count_is_null_until_full_observation_window():
    from mcp.tools.display_dashboard import processed_count

    now = datetime(2026, 10, 21, 12, tzinfo=UTC)
    assert processed_count(9, now, datetime(2026, 10, 20, 12, 1, tzinfo=UTC)) is None
    assert processed_count(9, now, datetime(2026, 10, 20, 12, tzinfo=UTC)) == 9


@pytest.mark.unit
def test_request_rejects_unknown_or_duplicate_workspaces():
    from mcp.tools.display_dashboard import DisplayDashboardRequest

    with pytest.raises(ValidationError):
        DisplayDashboardRequest(workspaces=["design", "disruption"])
    with pytest.raises(ValidationError):
        DisplayDashboardRequest(workspaces=["design", "design"])


@pytest.mark.unit
@pytest.mark.asyncio
async def test_dashboard_keeps_calendar_and_queue_when_metric_migration_is_absent(monkeypatch):
    from mcp.tools import display_dashboard as dashboard

    class Rows:
        def mappings(self):
            return self

        def all(self):
            return [{"day": "20261020"}]

    class Session:
        def __init__(self, _engine):
            self.calls = 0

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            pass

        async def execute(self, _sql, _params):
            self.calls += 1
            if self.calls == 1:
                return Rows()
            raise RuntimeError("column not yet migrated")

    async def streams(_url):
        return {
            "streams": [
                {
                    "stream": "stream:posts:parsed",
                    "group": "enrichment_workers",
                    "lag": 3,
                    "pending": 1,
                    "last_delivered_id": "123-0",
                    "oldest_pending_age_seconds": 2,
                    "consumers": [{"idle_seconds": 1}],
                }
            ]
        }

    monkeypatch.setattr(dashboard, "AsyncSession", Session)
    monkeypatch.setattr(dashboard, "get_engine", lambda: object())
    monkeypatch.setattr(dashboard, "read_enrichment_queue", streams)
    result = await dashboard.get_display_dashboard(dashboard.DisplayDashboardRequest())
    assert result["calendar"] == {"available": True, "days": ["20261020"]}
    assert result["pipeline"] == {
        "waiting": 3,
        "in_progress": 1,
        "processed_24h": None,
        "state": "working",
    }


@pytest.mark.unit
@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["pending", "consumers"])
async def test_enrichment_read_preserves_counts_but_marks_diagnostics_unknown(monkeypatch, failure):
    from mcp.tools import display_dashboard as dashboard

    class Redis:
        async def xinfo_groups(self, _stream):
            return [
                {"name": "enrichment_workers", "lag": 5, "pending": 1, "last-delivered-id": "123-0"}
            ]

        async def xpending_range(self, *_args):
            if failure == "pending":
                raise RuntimeError("xp failed")
            return [{"message_id": "123-0"}]

        async def xinfo_consumers(self, *_args):
            if failure == "consumers":
                raise RuntimeError("consumer failed")
            return [{"name": "worker-1", "idle": 1000}]

        async def aclose(self):
            pass

    monkeypatch.setattr(dashboard.aioredis, "from_url", lambda *_args, **_kwargs: Redis())
    snapshot = await dashboard.read_enrichment_queue("redis://example")
    assert dashboard.pipeline_snapshot(snapshot["streams"]) == {
        "waiting": 5,
        "in_progress": 1,
        "state": "unavailable",
    }
