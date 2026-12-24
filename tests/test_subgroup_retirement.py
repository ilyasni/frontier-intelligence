"""Only superseded emerging parents from the processed cohort are retired."""

import pytest

from worker.services.subgroup_retirement import retire_subgroup_parents


class _Result:
    def __init__(self, ids):
        self.ids = ids

    def scalars(self):
        return self

    def all(self):
        return self.ids


class _Session:
    def __init__(self, returned_ids=()):
        self.returned_ids = list(returned_ids)
        self.calls = []

    async def execute(self, query, params):
        self.calls.append((str(query), params))
        return _Result(self.returned_ids)


def _old(signal_id, docs, workspace="design"):
    return {
        "id": signal_id,
        "workspace_id": workspace,
        "signal_key": signal_id,
        "doc_ids": docs,
    }


@pytest.mark.asyncio
async def test_claim_with_overlapping_docs_has_an_independent_lifecycle():
    session = _Session()
    claim = {**_old("claim", ["d"]), "signal_key": "claim-evidence:abc"}
    await retire_subgroup_parents(session, "design", [claim], {"d"}, set(), "run-7")
    assert session.calls == []


@pytest.mark.asyncio
async def test_retire_only_affected_local_parent_and_mark_superseded():
    session = _Session(["old-parent"])
    count = await retire_subgroup_parents(
        session,
        workspace_id="design",
        existing_emerging=[
            _old("old-parent", ["doc-1", "doc-2"]),
            _old("unrelated", ["old-doc"]),
            _old("foreign", ["doc-1"], "ai_trends"),
        ],
        processed_doc_ids={"doc-1", "doc-3"},
        retained_emerging_ids=set(),
        run_id="run-7",
    )
    assert count == 1
    sql, params = session.calls[0]
    assert "UPDATE emerging_signals" in sql
    assert "workspace_id = :workspace_id" in sql
    assert "id = ANY" in sql
    assert "signal_stage = 'fading'" in sql
    assert "jsonb_build_object" in sql
    assert "superseded" in sql
    assert "updated_at = NOW()" in sql
    assert "RETURNING id" in sql
    assert params["workspace_id"] == "design"
    assert params["ids"] == ["old-parent"]
    assert params["run_id"] == "run-7"


@pytest.mark.asyncio
async def test_retained_emerging_id_is_untouched_even_when_docs_overlap():
    session = _Session()
    assert await retire_subgroup_parents(
        session, "design", [_old("retained", ["doc-1"])],
        {"doc-1"}, {"retained"}, "run-7",
    ) == 0
    assert session.calls == []


@pytest.mark.asyncio
async def test_promoted_stable_id_still_retires_emerging_counterpart():
    session = _Session(["same-id"])
    assert await retire_subgroup_parents(
        session, "design", [_old("same-id", ["doc-1"])],
        {"doc-1"}, set(), "run-7",
    ) == 1
    assert session.calls[0][1]["ids"] == ["same-id"]


@pytest.mark.asyncio
async def test_targeted_alias_counterpart_is_retired_without_direct_doc_overlap():
    session = _Session(["alias"])
    alias = {**_old("alias", ["previous-membership"]), "_subgroup_alias_overlap": True}
    assert await retire_subgroup_parents(
        session, "design", [alias], {"current-membership"}, set(), "run-7",
    ) == 1
    assert session.calls[0][1]["ids"] == ["alias"]


@pytest.mark.asyncio
async def test_no_processed_docs_or_no_matching_prior_rows_is_noop():
    session = _Session()
    assert await retire_subgroup_parents(
        session, "design", [_old("old", ["doc-1"])], set(), set(), "run-7"
    ) == 0
    assert await retire_subgroup_parents(
        session, "design", [_old("old", ["doc-1"])], {"doc-2"}, set(), "run-7"
    ) == 0
    assert session.calls == []


@pytest.mark.asyncio
async def test_idempotent_update_count_uses_rows_returned_by_database():
    session = _Session()
    assert await retire_subgroup_parents(
        session, "design", [_old("old", ["doc-1"])],
        {"doc-1"}, set(), "run-7",
    ) == 0
    sql, _ = session.calls[0]
    assert "subgroup" in sql
    assert "signal_stage <> 'fading'" in sql


@pytest.mark.asyncio
async def test_empty_workspace_is_rejected_without_update():
    session = _Session()
    with pytest.raises(ValueError, match="workspace_id"):
        await retire_subgroup_parents(
            session, "", [_old("old", ["doc-1"])], {"doc-1"}, set(), "run-7"
        )
    assert session.calls == []
