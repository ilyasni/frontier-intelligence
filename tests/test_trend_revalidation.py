"""A rejected design candidate must withdraw its prior stable index entry."""

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from worker.integrations import qdrant_client as qdrant_module
from worker.integrations.qdrant_client import QdrantFrontierClient
from worker.services.trend_revalidation import retract_trends, sync_retracted_trends


class _Result:
    def __init__(self, ids):
        self.ids = ids

    def scalar_one_or_none(self):
        return self.ids[0] if self.ids else None

    def scalars(self):
        return self

    def all(self):
        return self.ids


class _Session:
    def __init__(self, ids=()):
        self.ids = list(ids)
        self.calls = []

    async def execute(self, query, params):
        self.calls.append((str(query), params))
        return _Result(self.ids)


def _rejected(id="trend-1"):
    return {
        "id": id,
        "signal_key": "design-key",
        "reason": "source_diversity",
        "source_diversity_score": 0.25,
        "source_diversity_mode": "artifact_simpson_v1",
        "pairwise_cohesion": {"passed": True},
    }


@pytest.mark.asyncio
async def test_retract_updates_only_stable_row_in_workspace_and_records_new_evidence():
    session = _Session(["trend-1"])
    ids = await retract_trends(
        session, workspace_id="design", run_id="run-7",
        rejected=[_rejected()], retained_ids=set(),
    )
    assert ids == ["trend-1"]
    sql, params = session.calls[0]
    assert "UPDATE trend_clusters" in sql
    assert "workspace_id = :workspace_id" in sql
    assert "pipeline = 'stable'" in sql
    assert "pipeline = 'retracted'" in sql
    assert "signal_stage = 'weak'" in sql
    assert "jsonb_build_object" in sql
    assert "updated_at = NOW()" in sql
    assert "RETURNING id" in sql
    assert "DELETE" not in sql.upper()
    assert params["workspace_id"] == "design"
    assert params["id"] == "trend-1"
    assert params["run_id"] == "run-7"
    assert params["reason"] == "source_diversity"
    assert params["source_diversity_score"] == 0.25
    assert params["source_diversity_mode"] == "artifact_simpson_v1"
    assert json.loads(params["pairwise_cohesion"]) == {"passed": True}


@pytest.mark.asyncio
async def test_retract_skips_retained_and_empty_ids_without_query():
    session = _Session(["trend-1"])
    ids = await retract_trends(
        session, workspace_id="design", run_id="run-7",
        rejected=[_rejected(), _rejected("")], retained_ids={"trend-1"},
    )
    assert ids == []
    assert session.calls == []


@pytest.mark.asyncio
async def test_retract_is_idempotent_when_row_is_no_longer_stable():
    session = _Session()
    assert await retract_trends(
        session, workspace_id="design", run_id="run-7",
        rejected=[_rejected()], retained_ids=set(),
    ) == []
    assert len(session.calls) == 1


@pytest.mark.asyncio
async def test_sync_retries_all_retracted_ids_and_propagates_qdrant_failure():
    session = _Session(["trend-1", "trend-2"])
    qdrant = SimpleNamespace(delete_trend_clusters=AsyncMock(side_effect=RuntimeError("offline")))
    with pytest.raises(RuntimeError, match="offline"):
        await sync_retracted_trends(session, qdrant, "design")
    sql, params = session.calls[0]
    assert "pipeline = 'retracted'" in sql
    assert "workspace_id = :workspace_id" in sql
    assert params == {"workspace_id": "design"}
    qdrant.delete_trend_clusters.assert_awaited_once_with(
        workspace_id="design", cluster_ids=["trend-1", "trend-2"]
    )
    qdrant.delete_trend_clusters.reset_mock(side_effect=True)
    assert await sync_retracted_trends(session, qdrant, "design") == 2
    qdrant.delete_trend_clusters.assert_awaited_once_with(
        workspace_id="design", cluster_ids=["trend-1", "trend-2"]
    )


@pytest.mark.asyncio
async def test_sync_empty_result_avoids_qdrant_delete():
    session = _Session()
    qdrant = SimpleNamespace(delete_trend_clusters=AsyncMock())
    assert await sync_retracted_trends(session, qdrant, "design") == 0
    qdrant.delete_trend_clusters.assert_not_awaited()


@pytest.mark.asyncio
async def test_qdrant_delete_requires_workspace_and_filters_both_payload_fields(monkeypatch):
    class _Model:
        def __init__(self, **kwargs):
            self.__dict__.update(kwargs)

    for name in ("FilterSelector", "Filter", "FieldCondition", "MatchValue", "MatchAny"):
        monkeypatch.setattr(qdrant_module, name, _Model)
    client = QdrantFrontierClient.__new__(QdrantFrontierClient)
    client.trends_collection = "trend_clusters_active"
    client._ensure_trends_runtime_ready = AsyncMock()
    client.client = SimpleNamespace(delete=AsyncMock())
    await client.delete_trend_clusters(workspace_id="design", cluster_ids=["trend-1", "trend-2"])
    client._ensure_trends_runtime_ready.assert_awaited_once()
    kwargs = client.client.delete.await_args.kwargs
    assert kwargs["collection_name"] == "trend_clusters_active"
    assert kwargs["wait"] is True
    conditions = kwargs["points_selector"].filter.must
    assert len(conditions) == 2
    assert {c.key: vars(c.match) for c in conditions} == {
        "workspace_id": {"value": "design"},
        "cluster_id": {"any": ["trend-1", "trend-2"]},
    }
    with pytest.raises(ValueError):
        await client.delete_trend_clusters(workspace_id="", cluster_ids=["trend-1"])
    assert client.client.delete.await_count == 1
