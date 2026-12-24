"""Проверка порядка promotion, ограничений и кеша без сетевых вызовов."""
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from tests.test_design_subgroup_pipeline import post, run
from worker.services import semantic_clustering as sc


def test_auto_promote_cannot_bypass_enabled_practice_verifier(monkeypatch):
    actual = sc._temporal_metrics

    def positive(series, config):
        value = actual(series, config)
        value["velocity_score"] = 1.0
        return value

    monkeypatch.setattr(sc, "_temporal_metrics", positive)
    _, items = run(
        [post("a", [1, 0]), post("b", [1, 0])],
        trend_cluster_subgroup_auto_promote=True,
        trend_cluster_practice_verification="grounded_change_v1",
    )
    assert items[0]["signal_stage"] == "weak"
    assert items[0]["explainability"]["subgroup"]["proposed_stage"] == "stable"


@pytest.mark.parametrize("mode", ["disabled", "typo", None])
def test_missing_or_unknown_practice_mode_cannot_bypass_verification(monkeypatch, mode):
    actual = sc._temporal_metrics

    def positive(series, config):
        value = actual(series, config)
        value["velocity_score"] = 1.0
        return value

    monkeypatch.setattr(sc, "_temporal_metrics", positive)
    _, items = run(
        [post("a", [1, 0]), post("b", [1, 0])],
        trend_cluster_subgroup_auto_promote=True,
        trend_cluster_practice_verification=mode,
    )
    assert items[0]["signal_stage"] == "weak"


def candidate(key="one", proposed="stable", score=0.8):
    return {
        "workspace_id": "design", "signal_key": key, "signal_stage": "weak",
        "title": "An overbroad headline that was not verified",
        "signal_score": score, "doc_ids": ["a", "b"],
        "explainability": {
            "subgroup": {"proposed_stage": proposed},
            "promotion_block_reasons": ["subgroup_trend_evidence_unverified"],
        },
    }


def config(**kwargs):
    return {
        "trend_cluster_subgroup_mode": "artifact_complete_link_v1",
        "trend_cluster_subgroup_auto_promote": True,
        "trend_cluster_practice_verification": "grounded_change_v1",
        "trend_cluster_practice_max_per_run": 20,
        "trend_cluster_practice_max_seconds": 240,
        **kwargs,
    }


class Client:
    closed = False

    async def close(self):
        self.closed = True


async def verified(documents, client, *, workspace_id, input_digest):
    from worker.services.design_practice import VERSION
    return {"status": "verified", "version": VERSION, "input_digest": input_digest,
            "reasons": [], "claim": {"before": "old", "after": "new", "scope": "design"},
            "evidence": [{"doc_id": "a", "originator": "Alpha"},
                         {"doc_id": "b", "originator": "Beta"}]}


def supporting_metrics(item, verdict, posts, cfg):
    from copy import deepcopy
    return deepcopy(item)


async def evaluate(items, **kwargs):
    from worker.services.design_practice_gate import evaluate_candidates
    stable = []
    client = Client()
    summary = await evaluate_candidates(
        stable, items, posts=[post("a", [1, 0]), post("b", [1, 0])],
        cfg=kwargs.pop("cfg", config()), cache=kwargs.pop("cache", []),
        client_factory=lambda: client, route_fingerprint="test-route",
        verifier=kwargs.pop("verifier", verified),
        revalidator=kwargs.pop("revalidator", supporting_metrics), **kwargs,
    )
    return stable, items, summary, client


@pytest.mark.asyncio
async def test_verified_restores_exact_proposal_without_promoting_fading():
    stable, remaining, summary, client = await evaluate([
        candidate(), candidate("em", "emerging"), candidate("old", "fading"),
    ])
    assert [item["signal_stage"] for item in stable] == ["stable"]
    assert [item["signal_stage"] for item in remaining] == ["weak", "weak"]
    assert stable[0]["explainability"]["promotion_block_reasons"] == []
    assert summary["practice_verified"] == 2
    assert client.closed
    assert stable[0]["title"] == "new"
    assert stable[0]["explainability"]["practice_change"]["candidate_title"] == (
        "An overbroad headline that was not verified"
    )
    assert "duplicate_verified_practice" in remaining[0]["explainability"]["promotion_block_reasons"]


@pytest.mark.asyncio
async def test_emerging_proposal_is_not_upgraded_by_stable_support():
    def stable_support(item, *args):
        result = supporting_metrics(item, *args)
        result["explainability"]["subgroup"]["proposed_stage"] = "stable"
        return result

    stable, items, _, _ = await evaluate(
        [candidate("em", "emerging")], revalidator=stable_support,
    )
    assert not stable
    assert items[0]["signal_stage"] == "emerging"


@pytest.mark.asyncio
async def test_duplicate_support_restores_full_losing_candidate_and_cached_verdict():
    first, second = candidate("first"), candidate("second")
    second["title"] = "Original second title"
    second["existing_id"] = "old-signal"

    def narrowed(item, *args):
        result = supporting_metrics(item, *args)
        result.update(signal_score=0.99, doc_ids=["a"])
        return result

    stable, weak, _, _ = await evaluate([first, second], revalidator=narrowed)
    assert len(stable) == len(weak) == 1
    assert stable[0]["signal_key"] == "second"
    assert weak[0]["signal_key"] == "first"
    assert weak[0]["doc_ids"] == ["a", "b"]
    assert weak[0]["signal_score"] == 0.8
    assert weak[0]["title"] == "An overbroad headline that was not verified"
    assert weak[0]["explainability"]["practice_change"]["status"] == "verified"
    assert "duplicate_verified_practice" in weak[0]["explainability"]["promotion_block_reasons"]


@pytest.mark.asyncio
async def test_verified_evidence_needs_recomputed_support_metrics():
    for revalidator in [None, lambda *args: None]:
        stable, items, _, _ = await evaluate([candidate()], revalidator=revalidator)
        assert not stable
        assert items[0]["signal_stage"] == "weak"
        assert "practice_support_thresholds_not_met" in items[0]["explainability"]["promotion_block_reasons"]


@pytest.mark.asyncio
async def test_old_support_cannot_inherit_recent_unrelated_velocity():
    def old_support(item, *_args):
        result = supporting_metrics(item, None, None, None)
        result["explainability"]["subgroup"]["proposed_stage"] = "fading"
        result["velocity_score"] = -0.2
        return result

    stable, items, _, _ = await evaluate([candidate()], revalidator=old_support)
    assert not stable
    verdict = items[0]["explainability"]["practice_change"]
    assert verdict["support_assessment"]["proposed_stage"] == "fading"
    assert items[0]["title"] == "An overbroad headline that was not verified"


@pytest.mark.asyncio
async def test_support_metrics_replace_parent_and_preserve_identity_on_cache_hit():
    def narrow(item, *_args):
        result = supporting_metrics(item, None, None, None)
        result.update(signal_key="wrong-key", existing_id="wrong-id",
                      doc_ids=["a", "b"], velocity_score=0.1, signal_score=0.5)
        result["explainability"]["subgroup"]["proposed_stage"] = "emerging"
        return result

    original = candidate()
    original["existing_id"] = "keep-id"
    _, items, _, _ = await evaluate([original], revalidator=narrow)
    assert items[0]["signal_stage"] == "emerging"
    assert items[0]["signal_key"] == "one"
    assert items[0]["existing_id"] == "keep-id"
    assert items[0]["velocity_score"] == 0.1
    cached = items[0]["explainability"]["practice_change"]
    calls = []

    def recheck(item, *args):
        calls.append(item["signal_key"])
        result = narrow(item, *args)
        result["explainability"]["subgroup"]["proposed_stage"] = "fading"
        return result

    stable, items, summary, _ = await evaluate(
        [candidate()], cache=[cached], revalidator=recheck,
    )
    assert summary["practice_cache_hits"] == 1
    assert calls == ["one"]
    assert not stable
    assert items[0]["signal_stage"] == "weak"


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["rejected", "insufficient", "error"])
async def test_non_verified_evidence_never_promotes(status):
    async def reject(*args, **kwargs):
        return {"status": status, "reasons": ["not_demonstrated"]}

    stable, remaining, _, _ = await evaluate([candidate()], verifier=reject)
    assert not stable
    assert remaining[0]["signal_stage"] == "weak"
    assert remaining[0]["explainability"]["practice_change"]["status"] == status


@pytest.mark.asyncio
async def test_disabled_auto_promotion_still_records_success_without_promoting():
    stable, remaining, summary, _ = await evaluate(
        [candidate()], cfg=config(trend_cluster_subgroup_auto_promote=False),
    )
    assert not stable
    assert remaining[0]["signal_stage"] == "weak"
    assert summary["practice_verified"] == 1


@pytest.mark.asyncio
async def test_cached_verdict_requires_same_input_route_version_and_time():
    from worker.services.design_practice_gate import evaluate_candidates
    from worker.services.design_practice import VERSION, evidence_digest
    from worker.services.design_practice_gate import candidate_documents
    posts = [post("a", [1, 0]), post("b", [1, 0])]
    item = candidate()
    documents = candidate_documents(item, posts)
    now = datetime.now(UTC)
    saved = {
        **await verified(documents, None, workspace_id="design",
                         input_digest=evidence_digest(documents, "design")),
        "workspace_id": "design", "route_fingerprint": "test-route",
        "checked_at": now.isoformat(),
    }
    assert saved["version"] == VERSION

    async def unavailable(*args, **kwargs):
        return {"status": "error", "reasons": ["provider_down"]}

    for changes, expected in [
        ({}, True), ({"version": "old"}, False),
        ({"input_digest": "changed"}, False), ({"workspace_id": "auto_hmi"}, False),
        ({"route_fingerprint": "other-route"}, False),
        ({"checked_at": (now - timedelta(hours=7)).isoformat()}, False),
        ({"checked_at": (now + timedelta(hours=1)).isoformat()}, False),
        ({"status": "error"}, False),
    ]:
        stable, _, summary, _ = await evaluate(
            [candidate()], cache=[{**saved, **changes}], verifier=unavailable, now=now,
        )
        assert bool(stable) is expected, changes
        assert summary["practice_cache_hits"] == int(expected)


@pytest.mark.asyncio
async def test_run_cap_defers_candidates_and_cannot_promote_unchecked():
    stable, remaining, summary, _ = await evaluate(
        [candidate("one"), candidate("two")],
        cfg=config(trend_cluster_practice_max_per_run=1),
    )
    assert len(stable) == 1
    assert remaining[0]["explainability"]["practice_change"]["status"] == "insufficient"
    assert summary["practice_deferred"] == 1
    deferred = remaining[0]["explainability"]["practice_change"]
    stable, remaining, summary, _ = await evaluate(
        [candidate("two")], cache=[deferred],
    )
    assert len(stable) == 1
    assert summary["practice_cache_hits"] == 0


@pytest.mark.asyncio
async def test_missing_post_or_wrong_workspace_cannot_be_ignored():
    item = candidate()
    item["doc_ids"].append("missing")
    stable, remaining, _, _ = await evaluate([item])
    assert not stable
    assert "missing_documents" in remaining[0]["explainability"]["practice_change"]["reasons"]
    item = candidate()
    item["workspace_id"] = "auto_hmi"
    stable, remaining, summary, _ = await evaluate([item])
    assert not stable
    assert "practice_change" not in remaining[0]["explainability"]


@pytest.mark.asyncio
async def test_exception_and_timeout_fail_closed():
    async def broken(*args, **kwargs):
        raise RuntimeError("do not persist secret exception text")

    stable, remaining, _, _ = await evaluate([candidate()], verifier=broken)
    assert not stable
    assert "secret" not in str(remaining)


@pytest.mark.asyncio
async def test_live_route_change_during_verification_blocks_promotion(monkeypatch):
    from worker.services import design_practice_gate as gate
    states = iter(["route-a", "route-b"])

    async def route(_client):
        return next(states)

    monkeypatch.setattr(gate, "_route_fingerprint", route)
    stable, items = [], [candidate()]
    await gate.evaluate_candidates(
        stable, items, posts=[post("a", [1, 0]), post("b", [1, 0])],
        cfg=config(), cache=[], client_factory=Client, verifier=verified,
    )
    assert not stable
    assert items[0]["explainability"]["practice_change"]["status"] == "error"
    assert items[0]["explainability"]["practice_change"]["reasons"] == ["route_changed_during_check"]


@pytest.mark.asyncio
async def test_run_deadline_cancels_pending_verifier():
    import asyncio

    async def waiting(*args, **kwargs):
        await asyncio.Event().wait()

    stable, items, summary, client = await evaluate(
        [candidate()], verifier=waiting,
        cfg=config(trend_cluster_practice_max_seconds=0.01),
    )
    assert not stable
    assert items[0]["explainability"]["practice_change"]["status"] == "error"
    assert summary["practice_errors"] == 1
    assert client.closed


@pytest.mark.asyncio
async def test_core_verifies_before_persistence_and_drops_promoted_weak_snapshot(monkeypatch):
    async def empty(*args, **kwargs):
        return {}

    async def prior(*args, **kwargs):
        return []

    items = [candidate()]

    def results(*args, **kwargs):
        kwargs["weak_snapshots_out"].append({"signal_key": "one", "stage": "weak"})
        return [], items

    async def actual_gate(stable, emerging, **kwargs):
        from worker.services.design_practice_gate import evaluate_candidates
        kwargs["revalidator"] = supporting_metrics
        return await evaluate_candidates(
            stable, emerging, **kwargs, client_factory=Client,
            route_fingerprint="test-route", verifier=verified,
        )

    async def persist(*args, stable, emerging, **kwargs):
        assert len(stable) == 1
        assert not emerging
        assert stable[0]["explainability"]["practice_change"]["status"] == "verified"
        return {"confirmed"}, set()

    async def retired(*args, **kwargs):
        return 0

    async def snapshots(*args, snapshots, **kwargs):
        assert snapshots == []
        return 0

    monkeypatch.setattr(sc, "_load_series", empty)
    monkeypatch.setattr(sc, "_existing_for_subgroups", prior)
    monkeypatch.setattr(sc, "_signal_results", results)
    monkeypatch.setattr(sc, "evaluate_candidates", actual_gate)
    monkeypatch.setattr(sc, "_persist_signal_outputs", persist)
    monkeypatch.setattr(sc, "retire_subgroup_parents", retired)
    monkeypatch.setattr(sc, "_persist_weak_snapshots", snapshots)
    monkeypatch.setattr(sc, "_metrics", lambda *args, **kwargs: {})
    _, _, summary, _, touched, _ = await sc._run_signal_analysis_core(
        object(), workspace_id="design", run_id="run", cluster_cfg=config(),
        semantic=[{"cluster_id": "s", "posts": [post("a", [1, 0]), post("b", [1, 0])]}],
    )
    assert touched == {"confirmed"}
    assert summary["practice_verified"] == 1
    assert summary["signals_promoted_to_stable"] == 1


@pytest.mark.asyncio
async def test_unverified_brief_rephrasing_cannot_replace_checked_practice_claim(monkeypatch):
    monkeypatch.setattr(sc, "get_settings", lambda: SimpleNamespace(trend_brief_enabled=True))

    async def must_not_generate(*args, **kwargs):
        raise AssertionError("verified claims do not enter the unverified presentation chain")

    monkeypatch.setattr(sc, "_load_existing_briefs", must_not_generate)
    item = {
        "title": "Exactly checked change", "signal_key": "x", "doc_ids": ["a", "b"],
        "source_count": 2, "insight": "Verified evidence",
        "explainability": {"practice_change": {"status": "verified"}},
    }
    await sc._enrich_stable_briefs(object(), [item])
    assert item["title"] == "Exactly checked change"
    assert item["insight"] == "Verified evidence"


def test_artifact_preparation_keeps_full_text_and_one_document_per_copy():
    from worker.services.design_practice_gate import candidate_documents
    a = post("a", [1, 0], url="https://alpha.test/a", content="teaser")
    echo = post("echo", [1, 0], url="https://alpha.test/a",
                content="Detailed description of changed practice. " * 20)
    b = post("b", [1, 0], url="https://beta.test/b", content="Independent adoption")
    item = candidate()
    item["doc_ids"].append("echo")
    documents = candidate_documents(item, [a, echo, b])
    assert len(documents) == 2
    assert {doc["id"] for doc in documents} == {"echo", "b"}
    assert next(doc["content"] for doc in documents if doc["id"] == "echo") == echo.content
