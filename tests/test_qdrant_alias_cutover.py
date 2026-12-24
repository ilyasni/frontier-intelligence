from scripts import qdrant_alias_cutover as cutover


def test_preflight_errors_detect_schema_and_ratio_gaps() -> None:
    errors = cutover._preflight_errors(
        expected_dimension=2560,
        expected_distance="cosine",
        expects_sparse=True,
        current_count=100,
        target_count=70,
        target_dimension=2048,
        target_distance="dot",
        target_sparse_enabled=False,
        min_ratio=0.95,
    )

    assert "target_sparse_vector_missing" in errors
    assert any("target_dimension_mismatch" in item for item in errors)
    assert any("target_distance_mismatch" in item for item in errors)
    assert any("target_point_ratio_too_low" in item for item in errors)


def test_preflight_errors_accept_ready_target() -> None:
    errors = cutover._preflight_errors(
        expected_dimension=2560,
        expected_distance="cosine",
        expects_sparse=True,
        current_count=100,
        target_count=100,
        target_dimension=2560,
        target_distance="cosine",
        target_sparse_enabled=True,
        min_ratio=0.95,
    )

    assert errors == []


def test_alias_swap_operations_create_only_when_alias_missing(monkeypatch) -> None:
    monkeypatch.setattr(cutover, "CreateAlias", lambda **kwargs: {"create_alias": kwargs})
    monkeypatch.setattr(
        cutover,
        "CreateAliasOperation",
        lambda **kwargs: {"op": "create", **kwargs},
    )

    operations = cutover._alias_swap_operations(
        alias_name="frontier_docs_active",
        current_target=None,
        target_collection="frontier_docs__embeddingsgigar__dense_2560",
    )

    assert len(operations) == 1
    assert operations[0]["op"] == "create"


def test_alias_swap_operations_delete_then_create_on_cutover(monkeypatch) -> None:
    monkeypatch.setattr(cutover, "CreateAlias", lambda **kwargs: {"create_alias": kwargs})
    monkeypatch.setattr(cutover, "DeleteAlias", lambda **kwargs: {"delete_alias": kwargs})
    monkeypatch.setattr(
        cutover,
        "CreateAliasOperation",
        lambda **kwargs: {"op": "create", **kwargs},
    )
    monkeypatch.setattr(
        cutover,
        "DeleteAliasOperation",
        lambda **kwargs: {"op": "delete", **kwargs},
    )

    operations = cutover._alias_swap_operations(
        alias_name="frontier_docs_active",
        current_target="frontier_docs",
        target_collection="frontier_docs__embeddingsgigar__dense_2560",
    )

    assert [item["op"] for item in operations] == ["delete", "create"]


import pytest
from types import SimpleNamespace
from unittest.mock import AsyncMock

@pytest.mark.asyncio
async def test_all_aliases_swap_in_one_atomic_request(monkeypatch):
    status={kind:{"alias_name":kind+"_active","alias_target":kind+"_old","target_collection":kind+"_new","preflight_errors":[]} for kind in ("documents","trends")}
    monkeypatch.setattr(cutover,"qdrant_alias_status",AsyncMock(return_value=status))
    client=AsyncMock()
    monkeypatch.setattr(cutover,"AsyncQdrantClient",lambda **kwargs:client)
    await cutover.qdrant_alias_swap(SimpleNamespace(qdrant_url="unused"),kinds=["documents","trends"])
    client.update_collection_aliases.assert_awaited_once()
    assert len(client.update_collection_aliases.call_args.kwargs["change_aliases_operations"])==4

@pytest.mark.asyncio
async def test_bad_second_target_prevents_first_alias_swap(monkeypatch):
    status={kind:{"alias_name":kind+"_active","alias_target":kind+"_old","target_collection":kind+"_new","preflight_errors":[]} for kind in ("documents","trends")}
    status["trends"]["preflight_errors"]=["target_dimension_mismatch"]
    monkeypatch.setattr(cutover,"qdrant_alias_status",AsyncMock(return_value=status))
    client=AsyncMock()
    monkeypatch.setattr(cutover,"AsyncQdrantClient",lambda **kwargs:client)
    with pytest.raises(RuntimeError):
        await cutover.qdrant_alias_swap(SimpleNamespace(qdrant_url="unused"),kinds=["documents","trends"])
    client.update_collection_aliases.assert_not_awaited()
