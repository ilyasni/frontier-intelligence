"""Opt-in artifact-aware subgroup behavior; no labelled holdout data."""
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from worker.services import semantic_clustering as sc


NOW = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)


def post(post_id: str, vector: list[float], *, hours: int = 1,
         url: str | None = None, source: str | None = None,
         content: str | None = None, title: str | None = None) -> sc.ClusterPost:
    return sc.ClusterPost(
        post_id=post_id, workspace_id="design", source_id=source or post_id,
        content=content if content is not None else f"Independent design observation {post_id}",
        published_at=NOW - timedelta(hours=hours), relevance_score=0.9,
        source_score=0.8, tags=["design"], title=title or f"Design observation {post_id}",
        url=url or f"https://example.com/{post_id}", vector=vector,
    )


def cfg(**overrides):
    return {
        "trend_cluster_subgroup_mode": "artifact_complete_link_v1",
        "trend_cluster_similarity_threshold": 0.7,
        "trend_cluster_max_gap_hours": 24,
        "trend_cluster_min_semantic_clusters": 1,
        "trend_cluster_min_docs": 2,
        "trend_cluster_stable_threshold": 0.0,
        "trend_cluster_emerging_threshold": 0.0,
        "trend_cluster_min_source_diversity": 0.0,
        "trend_cluster_source_diversity_mode": "artifact_simpson_v1",
        "trend_cluster_require_pairwise_cohesion": True,
        "cluster_min_evidence_count": 1,
        "signal_short_window_hours": 24,
        "signal_baseline_window_days": 14,
        "signal_velocity_weight": 0.14,
        "signal_acceleration_weight": 0.1,
        "change_point_min_size": 2,
        "change_point_recent_hours": 48,
        "signal_min_source_count": 1,
        "persist_weak_signals": True,
        **overrides,
    }


def semantic(posts):
    result = sc._semantic_results(posts, [[item] for item in posts], [])
    for i, item in enumerate(result):
        item["cluster_id"] = f"semantic-{i}"
    return result


def run(posts, *, existing_trends=None, existing_emerging=None, rejected=None, **overrides):
    items = semantic(posts)
    stable, emerging = sc._signal_results(
        items, existing_trends or [], existing_emerging or [], cfg(**overrides),
        rejected_trends_out=rejected,
    )
    return items, stable + emerging


def test_atomic_echo_crosses_original_semantic_boundary_and_bridge_splits() -> None:
    a = post("a", [1, 0], url="https://example.com/shared", source="a")
    echo = post("echo", [1, 0], url="https://example.com/shared?utm_source=copy", source="mirror")
    bridge = post("bridge", [1, 1], source="bridge")
    b = post("b", [0, 1], source="b")
    items, signals = run([a, echo, bridge, b])
    assert sorted(tuple(signal["doc_ids"]) for signal in signals) == [
        ("a", "bridge", "echo"), ("b", "bridge"),
    ]
    paired = next(signal for signal in signals if "echo" in signal["doc_ids"])
    assert paired["semantic_cluster_ids"] == sorted(
        item["cluster_id"] for item in items if item["doc_ids"][0] in paired["doc_ids"]
    )
    assert paired["explainability"]["subgroup"]["independent_artifact_count"] == 2
    assert paired["explainability"]["subgroup"]["raw_doc_count"] == 3
    assert paired["explainability"]["subgroup"]["algorithm"] == "bounded_cliques_v1"


def test_stronger_overlapping_pair_does_not_consume_three_unit_clique() -> None:
    import math

    def angled(degrees: int) -> list[float]:
        value = math.radians(degrees)
        return [math.cos(value), math.sin(value)]

    posts = [post("a", angled(-20)), post("b", angled(0)),
             post("c", angled(10)), post("d", angled(35))]
    _, signals = run(posts, trend_cluster_similarity_threshold=0.85)
    assert sorted(tuple(signal["doc_ids"]) for signal in signals) == [
        ("a", "b", "c"), ("c", "d"),
    ]
    assert all(signal["explainability"]["pairwise_cohesion"]["passed"] for signal in signals)


def test_source_balance_uses_atomic_artifacts_without_re_deduping_composite_title() -> None:
    teaser = post("teaser", [1, 0], hours=101, source="first",
                  url="https://example.com/one", title="Early teaser")
    full = post("full", [1, 0], hours=1, source="copy",
                url="https://example.com/one?utm_source=feed",
                title="Shared long title from complete article",
                content="Long complete body. " * 130)
    distinct = post("distinct", [1, 0], hours=100, source="second",
                    url="https://example.com/two",
                    title=full.title, content="A very different body. " * 130)
    _, signals = run([teaser, full, distinct], trend_cluster_max_gap_hours=120)
    assert len(signals) == 1
    assert signals[0]["independent_artifact_count"] == 2
    assert signals[0]["source_diversity_score"] == 0.5
    assert signals[0]["explainability"]["source_diversity"]["artifact_count"] == 2


def test_late_echo_does_not_change_equal_bridge_partition() -> None:
    a = post("a", [1, 0], url="https://example.com/a")
    bridge = post("bridge", [1, 1])
    c = post("c", [0, 1])
    _, baseline = run([a, bridge, c])
    baseline_groups = sorted(tuple(signal["doc_ids"]) for signal in baseline)
    assert len(baseline_groups) == 2
    for index in range(16):
        echo = post(f"echo-{index}", [1, 0], hours=0,
                    url="https://example.com/a?utm_source=mirror")
        _, result = run([a, bridge, c, echo])
        groups = sorted(tuple(doc_id for doc_id in signal["doc_ids"]
                              if doc_id != echo.post_id) for signal in result)
        assert groups == baseline_groups


def test_full_article_embedding_repairs_early_teaser_without_changing_arrival_vote() -> None:
    teaser = post("teaser", [0, 1], hours=5, source="first",
                  url="https://example.com/article", content="Brief teaser")
    full = post("full", [1, 0], hours=3, source="syndicated",
                url="https://example.com/article?utm_source=rss",
                content="Detailed article body. " * 130)
    independent = post("independent", [1, 0], hours=2, source="second",
                       content="Independent full article. " * 100)
    _, signals = run([teaser, full, independent],
                     trend_cluster_similarity_threshold=0.85)
    assert len(signals) == 1
    signal = signals[0]
    assert signal["doc_ids"] == ["full", "independent", "teaser"]
    assert [post.post_id for post in signal["series_posts"]] == ["teaser", "independent"]
    assert signal["series_posts"][0].published_at == teaser.published_at
    assert signal["series_posts"][0].source_id == "first"
    assert signal["source_ids"] == ["first", "second"]
    assert signal["explainability"]["subgroup"]["artifact_embedding_post_ids"] == {
        "independent": "independent", "teaser": "full",
    }

    late_copy = post("late-copy", [1, 0], hours=0, source="mirror",
                     url="https://example.com/article?utm_source=late",
                     content=full.content)
    _, repeated = run([teaser, full, independent, late_copy],
                      trend_cluster_similarity_threshold=0.85)
    assert len(repeated) == 1
    assert repeated[0]["explainability"]["subgroup"]["artifact_embedding_post_ids"]["teaser"] == "full"
    assert [post.post_id for post in repeated[0]["series_posts"]] == ["teaser", "independent"]


def test_duplicate_echo_has_one_vote_in_series_and_doc_gate() -> None:
    origin = post("origin", [1, 0], hours=2, url="https://example.com/shared")
    echo = post("echo", [1, 0], hours=1, url="https://example.com/shared?utm_x=1")
    _, signals = run([origin, echo], trend_cluster_min_docs=2)
    assert len(signals) == 1
    signal = signals[0]
    assert signal["doc_ids"] == ["echo", "origin"]
    assert [item.post_id for item in signal["series_posts"]] == ["origin"]
    assert signal["source_count"] == 1
    assert signal["independent_artifact_count"] == 1
    assert signal["signal_stage"] != "stable"


def test_identity_is_one_to_one_and_prior_stables_are_revalidated() -> None:
    a = post("a", [1, 0])
    b = post("b", [1, 1])
    c = post("c", [0, 1])
    old = [
        {"id": "old-trend", "workspace_id": "design", "cluster_key": "old-key",
         "doc_ids": ["a", "b", "c"]},
        {"id": "foreign", "workspace_id": "auto_hmi", "cluster_key": "foreign-key",
         "doc_ids": ["a", "b", "c"]},
    ]
    rejected = []
    _, signals = run([a, b, c], existing_trends=old, rejected=rejected)
    assert len(signals) == 2
    assert sum(signal["existing_id"] == "old-trend" for signal in signals) == 1
    assert {item["id"] for item in rejected} == {"old-trend"}
    assert rejected[0]["reason"] == "subgroup_revalidation"


def test_identity_reuse_is_stable_after_many_late_artifact_copies() -> None:
    a = post("a", [1, 0], hours=5, url="https://example.com/a")
    b = post("b", [1, 0], hours=4, url="https://example.com/b")
    copies = [post(f"copy-{i:02d}", [1, 0], hours=0,
                   url=f"https://example.com/a?utm_source={i}") for i in range(20)]
    old = [{"id": "old", "workspace_id": "design", "cluster_key": "old-key",
            "doc_ids": ["a", "b"]}]
    _, signals = run([a, b, *copies], existing_trends=old)
    assert len(signals) == 1
    assert signals[0]["existing_id"] == "old"
    assert signals[0]["signal_key"] == "old-key"


def test_clique_truncation_is_visible_in_explainability(monkeypatch: pytest.MonkeyPatch) -> None:
    actual = sc.coherent_candidates

    def constrained(*args, **kwargs):
        return actual(*args, max_states=1, **kwargs)

    monkeypatch.setattr(sc, "coherent_candidates", constrained)
    _, signals = run([post("a", [1, 0]), post("b", [1, 1]), post("c", [0, 1])])
    assert signals
    assert all(signal["explainability"]["subgroup"]["truncated"] for signal in signals)
    assert all(signal["explainability"]["subgroup"]["visited_states"] == 1
               for signal in signals)


def test_legacy_default_matches_explicit_legacy_mode() -> None:
    posts = [post("a", [1, 0]), post("b", [1, 1]), post("c", [0, 1])]
    items = semantic(posts)
    base = cfg()
    del base["trend_cluster_subgroup_mode"]
    default = sc._signal_results(items, [], [], base)
    explicit = sc._signal_results(items, [], [], {**base, "trend_cluster_subgroup_mode": "legacy"})
    assert [sorted(item["doc_ids"]) for layer in default for item in layer] == [
        sorted(item["doc_ids"]) for layer in explicit for item in layer
    ]


def test_index_payload_counts_artifacts_and_preserves_raw_count() -> None:
    item = {
        "workspace_id": "design", "signal_key": "key", "title": "Trend",
        "doc_ids": ["origin", "echo", "independent"],
        "independent_artifact_count": 2, "source_count": 2,
    }
    payload = sc._trend_cluster_index_payload("trend-id", "run-id", item)
    assert payload["doc_count"] == 2
    assert payload["raw_doc_count"] == 3
    assert "2 материалов" in payload["index_text"]


@pytest.mark.asyncio
async def test_disabled_brief_fallback_counts_independent_artifacts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(sc, "get_settings", lambda: SimpleNamespace(trend_brief_enabled=False))
    item = {"doc_ids": ["origin", "echo", "independent"],
            "independent_artifact_count": 2, "source_count": 2}
    await sc._enrich_stable_briefs(object(), [item])
    assert item["insight"].startswith("2 материалов")


def test_subgroup_candidate_requires_verification_even_with_explicit_auto_promotion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    actual_temporal = sc._temporal_metrics

    def positive_temporal(series, config):
        result = actual_temporal(series, config)
        result["velocity_score"] = 1.0
        return result

    monkeypatch.setattr(sc, "_temporal_metrics", positive_temporal)
    posts = [post("a", [1, 0], source="one"),
             post("b", [1, 0], source="two")]
    _, held = run(posts)
    _, promoted = run(posts, trend_cluster_subgroup_auto_promote=True)
    assert len(held) == len(promoted) == 1
    assert promoted[0]["signal_stage"] == "weak"
    assert held[0]["signal_stage"] == "weak"
    assert held[0]["explainability"]["subgroup"]["proposed_stage"] == "stable"
    assert "subgroup_trend_evidence_unverified" in held[0]["explainability"]["promotion_block_reasons"]


@pytest.mark.asyncio
async def test_retirement_cohort_uses_only_posts_with_vectors(monkeypatch: pytest.MonkeyPatch) -> None:
    async def empty(*args, **kwargs):
        return {}

    async def recent_only(*args, **kwargs):
        raise AssertionError("new subgroup mode must fetch old overlapping rows without an age cutoff")

    async def prior(*args, **kwargs):
        return []

    async def persisted(*args, **kwargs):
        return set(), set()

    async def retired(session, workspace_id, existing, processed, retained, run_id):
        return len(processed)

    async def snapshots(*args, **kwargs):
        return 0

    monkeypatch.setattr(sc, "_load_series", empty)
    monkeypatch.setattr(sc, "_existing", recent_only)
    monkeypatch.setattr(sc, "_existing_for_subgroups", prior, raising=False)
    monkeypatch.setattr(sc, "_signal_results", lambda *args, **kwargs: ([], []))
    monkeypatch.setattr(sc, "_persist_signal_outputs", persisted)
    monkeypatch.setattr(sc, "retire_subgroup_parents", retired)
    monkeypatch.setattr(sc, "_persist_weak_snapshots", snapshots)
    monkeypatch.setattr(sc, "_metrics", lambda *args, **kwargs: {})

    semantic = [{"cluster_id": "semantic-1", "doc_ids": ["visible", "no-vector"],
                 "posts": [post("visible", [1, 0])]}]
    _, _, summary, _, _, _ = await sc._run_signal_analysis_core(
        object(), workspace_id="design", run_id="run-id", cluster_cfg=cfg(), semantic=semantic,
    )
    assert summary["emerging_parents_retired"] == 1
